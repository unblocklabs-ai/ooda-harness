function formatProse(text: string): string {
  // Hide inline code while formatting the surrounding prose, including headings containing code.
  const code: string[] = [];
  let marker = "\0";
  while (text.includes(marker)) marker += "\0";
  const protectedText = text.replace(/(?<!\x60)(\x60+)(?!\x60)[\s\S]*?(?<!\x60)\1(?!\x60)/g, (span) => {
    return marker + (code.push(span) - 1) + "\x01";
  });
  return protectedText
    .replace(/(?<!\\)\[([^\]\r\n]+)\]\(((?:[^\s()<>|]|\([^\s()<>|]*\))+)\)/g, "<$2|$1>")
    .replace(/(?<!\\)\*\*(.+?)\*\*/g, "*$1*")
    .replace(/(?<!\\)~~(.+?)~~/g, "~$1~")
    .replace(/^( {0,3})#{1,6}[ \t]+([^\r\n]+)/gm, (_match, indent: string, title: string) => {
      const heading = title.replace(/[ \t]+#+[ \t]*$/, "").trim();
      return indent + (heading.startsWith("*") && heading.endsWith("*") ? heading : "*" + heading + "*");
    })
    .replace(new RegExp(marker + "(\\d+)\\x01", "g"), (_match, index: string) => code[Number(index)]);
}

export function markdownToSlack(text: string): string {
  let result = "";
  let offset = 0;
  let fence: string | undefined;
  for (const match of text.matchAll(/^ {0,3}(\x60{3,}|~{3,})([^\r\n]*)(?:\r?\n|$)/gm)) {
    const [line, delimiter, suffix] = match;
    if (fence) {
      if (delimiter[0] !== fence[0] || delimiter.length < fence.length || suffix.trim()) continue;
      const end = match.index + line.length;
      result += text.slice(offset, end);
      offset = end;
      fence = undefined;
    } else if (delimiter[0] !== "\x60" || !suffix.includes("\x60")) {
      result += formatProse(text.slice(offset, match.index));
      offset = match.index;
      fence = delimiter;
    }
  }
  // An unfinished streamed fence is still code.
  return result + (fence ? text.slice(offset) : formatProse(text.slice(offset)));
}
