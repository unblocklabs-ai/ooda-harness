/**
 * Zero-dependency multi-field Okapi BM25 ranker for tool discovery and whisperer fallback.
 *
 * Fields are weighted separately (`name` > `namespace` > `description`), with only `description`
 * length-normalized so long names or namespace tags do not penalize a tool. Ranking order:
 * 1. Exact tool name / compound identifier match
 * 2. Distinct query term coverage across all fields
 * 3. Multi-field BM25 score (with full local-name match bonus)
 * 4. Deterministic ascending tool name tie-breaker
 */

export interface Bm25Document {
  name: string;
  namespace?: string;
  description: string;
}

export interface Bm25Match {
  name: string;
  score: number;
  covered: number;
  exact: boolean;
}

const wordSegmenter = new Intl.Segmenter(undefined, { granularity: "word" });

const STOP_WORDS = new Set([
  "a", "an", "and", "are", "as", "at", "be", "by", "for", "from",
  "in", "is", "it", "of", "on", "or", "that", "the", "this", "to", "with",
]);

const K1 = 1.2;
const B = 0.75;
/** Exceeds max description term weight (`k1 + 1 = 2.2`) so a name hit beats any description repetition. */
const NAME_WEIGHT = 3.0;
/** Exceeds a single average-length description hit (~1.0) while remaining below direct name matches. */
const NAMESPACE_WEIGHT = 1.5;

/** Lightweight singularizer so `invoices` matches `invoice` and `searches` matches `search`. */
function stem(term: string): string {
  if (term.length > 4 && term.endsWith("ies")) return `${term.slice(0, -3)}y`;
  if (term.length > 4 && /(ches|shes|sses|xes|zes)$/u.test(term)) return term.slice(0, -2);
  if (term.length > 3 && term.endsWith("s") && !term.endsWith("ss")) return term.slice(0, -1);
  return term;
}

/** Splits camelCase, snake_case, kebab-case, and Unicode words into normalized lowercase terms. */
export function tokenize(text: string): string[] {
  const normalized = text
    .normalize("NFC")
    .replace(/([a-z0-9])([A-Z])/gu, "$1 $2")
    .replace(/([A-Z]+)([A-Z][a-z])/gu, "$1 $2")
    .toLowerCase()
    .replace(/[^\p{L}\p{M}\p{N}]+/gu, " ");

  const words = /^[a-z0-9 ]*$/u.test(normalized)
    ? normalized.split(" ")
    : Array.from(wordSegmenter.segment(normalized), (segment) => (segment.isWordLike ? segment.segment : ""));

  const terms: string[] = [];
  for (const word of words) {
    if (!word || STOP_WORDS.has(word)) continue;
    terms.push(/^[a-z0-9]+$/u.test(word) ? stem(word) : word);
  }
  return terms;
}

function normalizeName(name: string): string {
  return name.trim().toLowerCase().replace(/[^a-z0-9_$]/gu, "_");
}

function extractNormalizedIdentifiers(query: string): Set<string> {
  const identifiers = new Set<string>();
  for (const match of query.matchAll(/[A-Za-z0-9][A-Za-z0-9_$-]*/gu)) {
    identifiers.add(normalizeName(match[0]));
  }
  return identifiers;
}

function isExactNameMatch(exactQuery: string, queryIdentifiers: Set<string>, doc: IndexedDocument): boolean {
  const { normalizedName, isCompound, localName, isLocalCompound } = doc;
  if (!normalizedName) return false;
  if (normalizedName === exactQuery || normalizedName.endsWith(`__${exactQuery}`)) return true;
  if (isCompound && queryIdentifiers.has(normalizedName)) return true;
  if (localName !== undefined && isLocalCompound && queryIdentifiers.has(localName)) return true;
  return false;
}

interface IndexedDocument {
  name: string;
  normalizedName: string;
  isCompound: boolean;
  localName?: string;
  isLocalCompound: boolean;
  nameTerms: Set<string>;
  localNameTerms: string[];
  namespaceTerms: Set<string>;
  descriptionCounts: Map<string, number>;
  descriptionLength: number;
}

const MAX_INDEXED_DOC_CACHE = 4_096;
const indexedDocCache = new Map<string, IndexedDocument>();

function indexDocument(doc: Bm25Document): IndexedDocument {
  const key = `${doc.name}\0${doc.namespace ?? ""}\0${doc.description}`;
  const cached = indexedDocCache.get(key);
  if (cached) return cached;

  const descriptionCounts = new Map<string, number>();
  let descriptionLength = 0;
  for (const term of tokenize(doc.description)) {
    descriptionCounts.set(term, (descriptionCounts.get(term) ?? 0) + 1);
    descriptionLength += 1;
  }
  const segments = doc.name.split("__");
  const localSegment = segments[segments.length - 1] ?? doc.name;
  const normalizedName = normalizeName(doc.name);
  const isCompound = normalizedName.includes("_") || /[a-z0-9][A-Z]/u.test(doc.name);
  const sepIdx = normalizedName.lastIndexOf("__");
  const localName = sepIdx !== -1 ? normalizedName.slice(sepIdx + 2) : undefined;
  const rawLocal = sepIdx !== -1 ? doc.name.slice(doc.name.lastIndexOf("__") + 2) : "";
  const isLocalCompound = localName !== undefined && (localName.includes("_") || /[a-z0-9][A-Z]/u.test(rawLocal));

  const indexed: IndexedDocument = {
    name: doc.name,
    normalizedName,
    isCompound,
    localName,
    isLocalCompound,
    nameTerms: new Set(tokenize(doc.name)),
    localNameTerms: [...new Set(tokenize(localSegment))],
    namespaceTerms: new Set(tokenize(doc.namespace ?? "")),
    descriptionCounts,
    descriptionLength,
  };
  if (indexedDocCache.size >= MAX_INDEXED_DOC_CACHE) indexedDocCache.clear();
  indexedDocCache.set(key, indexed);
  return indexed;
}

/** Ranks `documents` against `query`, returning every positive match; callers filter before applying any top-K. */
export function rankToolsBm25(query: string, documents: readonly Bm25Document[]): Bm25Match[] {
  const queryTerms = new Set(tokenize(query));
  if (queryTerms.size === 0 || documents.length === 0) return [];

  const indexed = documents.map(indexDocument);
  const totalLength = indexed.reduce((sum, doc) => sum + doc.descriptionLength, 0);
  const averageLength = totalLength / indexed.length || 1;

  const idf = new Map<string, number>();
  for (const term of queryTerms) {
    let frequency = 0;
    for (const doc of indexed) {
      if (doc.nameTerms.has(term) || doc.namespaceTerms.has(term) || doc.descriptionCounts.has(term)) {
        frequency += 1;
      }
    }
    const termIdf = Math.log(1 + (indexed.length - frequency + 0.5) / (frequency + 0.5));
    idf.set(term, termIdf);
  }

  const exactQuery = normalizeName(query);
  const queryIdentifiers = extractNormalizedIdentifiers(query);
  const matches: Bm25Match[] = [];

  for (const doc of indexed) {
    const norm = K1 * (1 - B + (B * doc.descriptionLength) / averageLength);
    let score = 0;
    let covered = 0;

    for (const term of queryTerms) {
      const count = doc.descriptionCounts.get(term) ?? 0;
      const descWeight = count > 0 ? (count * (K1 + 1)) / (count + norm) : 0;
      const weight =
        (doc.nameTerms.has(term) ? NAME_WEIGHT : 0)
        + (doc.namespaceTerms.has(term) ? NAMESPACE_WEIGHT : 0)
        + descWeight;
      if (weight > 0) covered += 1;
      score += (idf.get(term) ?? 0) * weight;
    }

    if (score <= 0) continue;
    if (doc.localNameTerms.length > 0 && doc.localNameTerms.every((term) => queryTerms.has(term))) {
      let localBonus = 0;
      for (const term of doc.localNameTerms) localBonus += idf.get(term) ?? 0;
      score += localBonus;
    }

    matches.push({
      name: doc.name,
      score,
      covered,
      exact: isExactNameMatch(exactQuery, queryIdentifiers, doc),
    });
  }

  matches.sort(
    (a, b) =>
      Number(b.exact) - Number(a.exact)
      || b.covered - a.covered
      || b.score - a.score
      || (a.name < b.name ? -1 : a.name > b.name ? 1 : 0),
  );

  return matches;
}
