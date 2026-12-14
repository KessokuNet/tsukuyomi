// The viewer's whole conversation with its server: the listed-artifact list
// and one artifact's metadata as JSON at `/api/artifacts` and
// `/api/artifacts/{id}` (bytes live only at `/{id}`, plus HTML at
// `/view/{id}` — see the server's module docs). The server's errors are
// `{"error": "…"}` or a plain sentence; either way the reader here surfaces
// the sentence, like the pots web page's ask() did.

/** `0031`'s tag: only `listed` is in the viewer list; `private` is reserved. */
export type ArtifactVisibility = "listed" | "unlisted" | "private";

export interface Artifact {
  id: string;
  name: string | null;
  about: string | null;
  size: number;
  content_type: string | null;
  source: string | null;
  by: string | null;
  sha256: string;
  kept_at: string;
  /** Viewer-side only (`0031`): absent from the list pages unless `listed`. */
  visibility: ArtifactVisibility;
}

async function errorMessage(response: Response): Promise<string> {
  try {
    const body: unknown = await response.clone().json();
    if (
      body !== null &&
      typeof body === "object" &&
      "error" in body &&
      typeof body.error === "string"
    ) {
      return body.error;
    }
  } catch {
    // Not JSON: the plain sentence below is the server's own.
  }
  const text = (await response.text()).trim();
  return text || `${response.status} ${response.statusText}`;
}

export async function listArtifacts(
  about: string | undefined,
  limit = 100,
  signal?: AbortSignal,
): Promise<Artifact[]> {
  const params = new URLSearchParams();
  if (about) params.set("about", about);
  params.set("limit", String(limit));
  const response = await fetch(`/api/artifacts?${params}`, {
    headers: { accept: "application/json" },
    signal,
  });
  if (!response.ok) {
    throw new Error(await errorMessage(response));
  }
  return (await response.json()) as Artifact[];
}

/** One artifact's metadata (not its bytes) from `/api/artifacts/{id}`. */
export async function getArtifact(
  id: string,
  signal?: AbortSignal,
): Promise<Artifact> {
  const response = await fetch(`/api/artifacts/${id}`, {
    headers: { accept: "application/json" },
    signal,
  });
  if (!response.ok) {
    throw new Error(await errorMessage(response));
  }
  return (await response.json()) as Artifact;
}

/** A byte count as a person reads it: the bot's own `size_of`, in miniature. */
export function formatSize(bytes: number): string {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}

export function formatKept(keptAt: string): string {
  const when = new Date(keptAt);
  return Number.isNaN(when.getTime()) ? keptAt : when.toLocaleString();
}

export function isArtifactId(value: string): boolean {
  return /^[0-9a-fA-F]{16}$/.test(value);
}

export type ArtifactKind =
  | "image"
  | "video"
  | "audio"
  | "html"
  | "markdown"
  | "latex"
  | "text"
  | "other";

const TEXT_TYPES = new Set([
  "application/json",
  "application/xml",
  "application/javascript",
  "application/x-javascript",
  "application/x-sh",
  "application/yaml",
  "application/toml",
]);

const EXTENSION_KINDS: Record<string, ArtifactKind> = {
  png: "image",
  jpg: "image",
  jpeg: "image",
  gif: "image",
  webp: "image",
  svg: "image",
  avif: "image",
  ico: "image",
  mp4: "video",
  webm: "video",
  mov: "video",
  mp3: "audio",
  wav: "audio",
  ogg: "audio",
  flac: "audio",
  txt: "text",
  md: "text",
  json: "text",
  csv: "text",
  html: "text",
  htm: "text",
  xml: "text",
};

/**
 * How the viewer renders an artifact, from its stored type. HTML, Markdown
 * and LaTeX are recognised by type first; under a *generic* type (absent, or
 * the opaque `application/octet-stream` default) the name's extension falls
 * back in the same way — `.html`, `.md`/`.markdown`, `.tex` — mirroring the
 * server's `/view/{id}` HTML decision and the pots artifact page's markdown
 * check (there scoped to any type; here an explicit type is a statement the
 * name does not override, so `text/plain` named `x.html` stays text). An
 * explicit type otherwise wins, with the extension kinds as the generic
 * type's last resort (`photo` put as opaque bytes still renders as an image).
 */
export function artifactKind(
  contentType: string | null | undefined,
  name: string | null | undefined,
): ArtifactKind {
  const type = (contentType ?? "").split(";")[0].trim().toLowerCase();
  if (type.startsWith("image/")) return "image";
  if (type.startsWith("video/")) return "video";
  if (type.startsWith("audio/")) return "audio";
  if (type === "text/html") return "html";
  if (type === "text/markdown" || type === "text/x-markdown") return "markdown";
  if (type === "text/x-latex" || type === "application/x-latex") return "latex";
  const generic = type === "" || type === "application/octet-stream";
  if (generic) {
    const ext = extensionOf(name);
    if (ext === "html" || ext === "htm") return "html";
    if (ext === "md" || ext === "markdown") return "markdown";
    if (ext === "tex") return "latex";
  }
  if (
    type.startsWith("text/") ||
    TEXT_TYPES.has(type) ||
    type.endsWith("+json") ||
    type.endsWith("+xml")
  ) {
    return "text";
  }
  if (generic) {
    return EXTENSION_KINDS[extensionOf(name)] ?? "other";
  }
  return "other";
}

/** A name's final extension, lowercased, or "" when it has none. */
function extensionOf(name: string | null | undefined): string {
  if (!name || !name.includes(".")) return "";
  return name.split(".").pop()?.toLowerCase() ?? "";
}
