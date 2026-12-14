import ReactMarkdown from "react-markdown";
import rehypeKatex from "rehype-katex";
import remarkGfm from "remark-gfm";
import remarkMath from "remark-math";
// KaTeX's stylesheet (and the woff2 fonts it references, which Vite emits as
// hashed assets beside it): bundled and embedded like the rest of `dist/`,
// so math draws offline with no vendored copy to keep in step — the pots web
// UI vendors the same files under kit/web/katex/ instead.
import "katex/dist/katex.min.css";

import { cn } from "@/lib/utils";

/**
 * Markdown (and TeX math in it) rendered the way the pots web UI renders
 * rich text (kaguya `kit/web/src/markdown.ts` + `math.ts`): unified under
 * react-markdown, GFM + math parsing, KaTeX output with `trust: false`
 * (\\href/\\url/\\includegraphics stay inert) and bad formulas shown as
 * source rather than thrown. Raw HTML in the source is never passed through
 * — react-markdown drops it by default, as pots' sanitiser did. Two pots
 * pieces are not ported: lazy-loading the KaTeX chunk (one embedded binary
 * has no chunk to save) and `remark-cjk-friendly` (emphasis around CJK text
 * parses plainly here, not friendly).
 */
export function MarkdownView({
  source,
  className,
}: {
  source: string;
  className?: string;
}) {
  return (
    <div className={cn("markdown", className)}>
      <ReactMarkdown
        remarkPlugins={[remarkGfm, remarkMath]}
        rehypePlugins={[
          [
            rehypeKatex,
            { throwOnError: false, strict: "ignore", trust: false },
          ],
        ]}
      >
        {texDelimiters(source)}
      </ReactMarkdown>
    </div>
  );
}

/**
 * `\(…\)` and `\[…\]` to remark-math's `$…$` and `$$…$$`, outside code
 * fences and code spans — pots' `texDelimiters`, ported as-is.
 */
export function texDelimiters(text: string): string {
  return text
    .split(
      /(^ {0,3}(?:```|~~~)[^\n]*\n[\s\S]*?(?:^ {0,3}(?:```|~~~)[ \t]*$|(?![\s\S]))|(`+)[\s\S]*?\2)/m,
    )
    .map((part, i) => {
      if (i % 3 !== 0) return i % 3 === 1 ? part : "";
      return part
        .replace(
          /\\\[([\s\S]+?)\\\]/g,
          (_match, tex: string) => `\n$$\n${tex.trim()}\n$$\n`,
        )
        .replace(/\\\(([\s\S]+?)\\\)/g, (_match, tex: string) => `$${tex.trim()}$`);
    })
    .join("");
}

/**
 * A standalone `.tex` source as Markdown the renderer above can draw: the
 * preamble (everything before `\begin{document}`) dropped, display-math
 * environments fenced as `$$…$$`, sectioning as headings, the common text
 * commands unwrapped, lists flattened to `-` items. KaTeX cannot typeset a
 * LaTeX document — this is the rendered view the brief asks for, with the
 * raw source still one download away; commands it does not know remain
 * visible as text rather than vanishing.
 */
export function texToMarkdown(source: string): string {
  let body = source;
  const begin = body.indexOf("\\begin{document}");
  if (begin >= 0) body = body.slice(begin + "\\begin{document}".length);
  const end = body.indexOf("\\end{document}");
  if (end >= 0) body = body.slice(0, end);
  // Comments run to end of line; an escaped \\% is a literal percent.
  body = body.replace(/(?<!\\)%.*$/gm, "");
  body = body.replace(
    /\\begin\{(equation\*?|align\*?|gather\*?|multline\*?|eqnarray\*?|displaymath|math)\}([\s\S]*?)\\end\{\1\}/g,
    (_match, _env: string, inner: string) =>
      `\n$$\n${inner.replace(/\\label\{[^{}]*\}/g, "").trim()}\n$$\n`,
  );
  const marks: Record<string, string> = {
    chapter: "#",
    section: "##",
    subsection: "###",
    subsubsection: "####",
    paragraph: "####",
  };
  body = body.replace(
    /\\(chapter|section|subsection|subsubsection|paragraph)\*?\{([^{}]*)\}/g,
    (_match, level: string, title: string) =>
      `\n\n${marks[level]} ${title.trim()}\n\n`,
  );
  body = body
    .replace(/\\textbf\{([^{}]*)\}/g, "**$1**")
    .replace(/\\(?:textit|emph)\{([^{}]*)\}/g, "*$1*")
    .replace(/\\texttt\{([^{}]*)\}/g, "`$1`")
    .replace(
      /\\(?:textrm|text|mathrm|mathbf|mathit|operatorname)\{([^{}]*)\}/g,
      "$1",
    )
    .replace(/\\url\{([^{}]*)\}/g, "[$1]($1)")
    .replace(
      /\\(?:begin|end)\{(?:itemize|enumerate|description|center|flushleft|flushright|quote|quotation|abstract)\*?\}/g,
      "\n",
    )
    .replace(/\\item\b/g, "\n- ")
    .replace(/\\ldots\b/g, "…")
    .replace(/\\dots\b/g, "…");
  return body;
}
