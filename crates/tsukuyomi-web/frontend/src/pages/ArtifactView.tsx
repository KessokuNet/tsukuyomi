import * as React from "react";
import { ArrowLeft, FileQuestion, FileDown } from "lucide-react";

import {
  type Artifact,
  artifactKind,
  formatKept,
  formatSize,
  isArtifactId,
  listArtifacts,
} from "@/api";
import { Badge } from "@/components/ui/badge";
import { buttonVariants } from "@/components/ui/button";
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card";
import { cn } from "@/lib/utils";
import { Link } from "@/router";

/** Text over this is offered as a download, not fetched into the page. */
const INLINE_TEXT_MAX = 2 * 1024 * 1024;

/**
 * One artifact, rendered the way its type asks: images natively, video and
 * audio in their players (over `/api/artifacts/{id}`, the bytes handler),
 * text in a scrollable block, everything else as a download. The metadata
 * comes from the same list endpoint the list page reads; the bytes'
 * existence and type are probed with a HEAD, so a direct link to a viewer
 * for a gone artifact says so instead of rendering an empty page.
 */
export function ArtifactView({ id }: { id: string }) {
  const [artifact, setArtifact] = React.useState<Artifact | null>(null);
  const [probeType, setProbeType] = React.useState<string | null>(null);
  const [textBody, setTextBody] = React.useState<string | null>(null);
  const [error, setError] = React.useState<string | null>(null);

  React.useEffect(() => {
    if (!isArtifactId(id)) {
      setError(`“${id}” is not an artifact id: 16 hex characters.`);
      return;
    }
    const controller = new AbortController();
    setArtifact(null);
    setProbeType(null);
    setTextBody(null);
    setError(null);

    const load = async () => {
      const probe = await fetch(`/api/artifacts/${id}`, {
        method: "HEAD",
        signal: controller.signal,
      }).catch((reason: unknown) => {
        throw reason instanceof Error ? reason : new Error(String(reason));
      });
      if (probe.status === 404) {
        throw new Error(`There is no artifact ${id}.`);
      }
      if (!probe.ok) {
        throw new Error(`${probe.status} ${probe.statusText}`);
      }
      setProbeType(probe.headers.get("content-type"));

      try {
        const listed = await listArtifacts(undefined, 100, controller.signal);
        setArtifact(listed.find((row) => row.id === id) ?? null);
      } catch {
        // The bytes answered; the metadata is a nicety on this path.
      }
    };

    load().catch((reason: unknown) => {
      if (!controller.signal.aborted) {
        setError(reason instanceof Error ? reason.message : String(reason));
      }
    });
    return () => controller.abort();
  }, [id]);

  const contentType = artifact?.content_type ?? probeType;
  const kind = artifactKind(contentType, artifact?.name);
  const tooLargeForInline =
    kind === "text" &&
    artifact !== null &&
    artifact.size > INLINE_TEXT_MAX;

  React.useEffect(() => {
    if (kind !== "text" || tooLargeForInline || error !== null) return;
    if (artifact === null && probeType === null) return;
    const controller = new AbortController();
    fetch(`/api/artifacts/${id}`, { signal: controller.signal })
      .then((response) => {
        if (!response.ok) throw new Error(`${response.status} ${response.statusText}`);
        return response.text();
      })
      .then(setTextBody)
      .catch((reason: unknown) => {
        if (!controller.signal.aborted) {
          setError(reason instanceof Error ? reason.message : String(reason));
        }
      });
    return () => controller.abort();
  }, [id, kind, tooLargeForInline, error, artifact, probeType]);

  const title = artifact?.name ?? id;
  const bytesUrl = `/api/artifacts/${id}`;
  const rawUrl = `/${id}`;

  return (
    <main className="mx-auto w-full max-w-5xl space-y-4 px-4 py-6">
      <div className="flex flex-wrap items-center gap-2">
        <Link
          to="/"
          className={cn(buttonVariants({ variant: "ghost", size: "sm" }))}
        >
          <ArrowLeft />
          Artifacts
        </Link>
        <span className="mx-1 h-4 w-px bg-border" aria-hidden="true" />
        <h1 className="min-w-0 truncate text-xl font-semibold">{title}</h1>
        <Badge variant="secondary" className="font-mono">
          {id}
        </Badge>
        <span className="ml-auto flex gap-2">
          <a href={rawUrl} className={cn(buttonVariants({ variant: "outline" }))}>
            Open raw
          </a>
          <a
            href={rawUrl}
            download={artifact?.name ?? id}
            className={cn(buttonVariants())}
          >
            <FileDown />
            Download
          </a>
        </span>
      </div>

      {error !== null && (
        <Card>
          <CardHeader>
            <CardTitle className="text-destructive">No artifact to show</CardTitle>
            <CardDescription>{error}</CardDescription>
          </CardHeader>
        </Card>
      )}

      {error === null && (
        <>
          <Card>
            <CardContent className="space-y-2 text-sm">
              <Row label="Type">
                {artifact ? (
                  <Badge variant="outline">
                    {artifact.content_type ?? "unknown"}
                  </Badge>
                ) : (
                  (probeType ?? "…")
                )}
              </Row>
              {artifact && (
                <>
                  <Row label="Size">{formatSize(artifact.size)}</Row>
                  <Row label="Kept">{formatKept(artifact.kept_at)}</Row>
                  <Row label="By">{artifact.by ?? "—"}</Row>
                  <Row label="Source">{artifact.source ?? "—"}</Row>
                  {artifact.about && <Row label="About">{artifact.about}</Row>}
                  <Row label="sha256">
                    <span className="break-all font-mono text-xs">
                      {artifact.sha256}
                    </span>
                  </Row>
                </>
              )}
            </CardContent>
          </Card>

          <Card>
            <CardContent>
              {kind === "image" && (
                <div className="flex justify-center">
                  <img
                    src={bytesUrl}
                    alt={title}
                    className="max-h-[70vh] w-auto rounded-md"
                  />
                </div>
              )}
              {kind === "video" && (
                <video
                  controls
                  preload="metadata"
                  src={bytesUrl}
                  className="max-h-[70vh] w-full rounded-md bg-black"
                />
              )}
              {kind === "audio" && (
                <audio controls src={bytesUrl} className="w-full" />
              )}
              {kind === "text" && tooLargeForInline && (
                <p className="py-4 text-center text-sm text-muted-foreground">
                  {formatSize(artifact?.size ?? 0)} of text — too large to show
                  inline; download it instead.
                </p>
              )}
              {kind === "text" && !tooLargeForInline &&
                (textBody === null ? (
                  <p className="py-4 text-sm text-muted-foreground">Loading…</p>
                ) : (
                  <pre className="max-h-[65vh] overflow-auto rounded-md bg-muted/50 p-4 font-mono text-sm whitespace-pre">
                    {textBody}
                  </pre>
                ))}
              {kind === "other" && (
                <div className="flex flex-col items-center gap-3 py-8 text-center">
                  <FileQuestion className="size-10 text-muted-foreground" />
                  <p className="text-sm text-muted-foreground">
                    This type has no inline rendering here — download the bytes.
                  </p>
                  <a
                    href={rawUrl}
                    download={artifact?.name ?? id}
                    className={cn(buttonVariants())}
                  >
                    <FileDown />
                    Download
                  </a>
                </div>
              )}
            </CardContent>
          </Card>
        </>
      )}

      {error === null && artifact === null && probeType === null && (
        <p className="text-sm text-muted-foreground">Loading artifact…</p>
      )}

    </main>
  );
}

function Row({
  label,
  children,
}: {
  label: string;
  children: React.ReactNode;
}) {
  return (
    <div className="flex gap-3">
      <span className="w-20 shrink-0 text-muted-foreground">{label}</span>
      <span className="min-w-0">{children}</span>
    </div>
  );
}
