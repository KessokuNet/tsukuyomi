// The viewer's whole conversation with its server: the artifact list as JSON,
// and one artifact's bytes at `/api/artifacts/{id}` (the same handler as the
// published `/{id}`). The server's errors are `{"error": "…"}` or a plain
// sentence; either way the reader here surfaces the sentence, like the pots
// web page's ask() did.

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

export type ArtifactKind = "image" | "video" | "audio" | "text" | "other";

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
 * How the viewer renders an artifact, from its stored type, falling back to
 * its name's extension when the type is the opaque default. A text
 * `text/html` artifact is shown as text, not frames: this is a file viewer,
 * and an artifact's markup is data here, not a page to execute.
 */
export function artifactKind(
  contentType: string | null | undefined,
  name: string | null | undefined,
): ArtifactKind {
  const type = (contentType ?? "").split(";")[0].trim().toLowerCase();
  if (type.startsWith("image/")) return "image";
  if (type.startsWith("video/")) return "video";
  if (type.startsWith("audio/")) return "audio";
  if (
    type.startsWith("text/") ||
    TEXT_TYPES.has(type) ||
    type.endsWith("+json") ||
    type.endsWith("+xml")
  ) {
    return "text";
  }
  if (type === "" || type === "application/octet-stream") {
    const ext = (name ?? "").split(".").pop()?.toLowerCase() ?? "";
    return EXTENSION_KINDS[ext] ?? "other";
  }
  return "other";
}
