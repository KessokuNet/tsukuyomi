import * as React from "react";
import { ArrowLeft, FileDown, FileQuestion, Info } from "lucide-react";

import {
  type Artifact,
  artifactKind,
  formatSize,
  getArtifact,
  isArtifactId,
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
import { MarkdownView, texToMarkdown } from "@/components/Markdown";
import { cn } from "@/lib/utils";
import { Link } from "@/router";

/** Text over this is offered as a download, not fetched into the page. */
const INLINE_TEXT_MAX = 2 * 1024 * 1024;
/** The kinds whose bytes are fetched and rendered as text here. */
const TEXTUAL = new Set(["text", "markdown", "latex"]);

/**
 * `/view/{id}`: the artifact itself, directly — no metadata summary on this
 * page (that is `/artifact/{id}`). HTML never reaches this component on the
 * normal path: the server serves HTML bytes at `/view/{id}` itself (the
 * binary's `view_dispatch`), so the iframe branch below is only the fallback
 * for a type/name disagreement between the server's decision and
 * `artifactKind` here. Metadata comes from `/api/artifacts/{id}`; every byte
 * this page renders or plays comes from `/{id}`.
 */
export function ArtifactView({ id }: { id: string }) {
  const [artifact, setArtifact] = React.useState<Artifact | null>(null);
  const [textBody, setTextBody] = React.useState<string | null>(null);
  const [error, setError] = React.useState<string | null>(null);

  React.useEffect(() => {
    if (!isArtifactId(id)) {
      setError(`“${id}” is not an artifact id: 16 hex characters.`);
      return;
    }
    const controller = new AbortController();
    setArtifact(null);
    setTextBody(null);
    setError(null);
    getArtifact(id, controller.signal)
      .then(setArtifact)
      .catch((reason: unknown) => {
        if (!controller.signal.aborted) {
          setError(reason instanceof Error ? reason.message : String(reason));
        }
      });
    return () => controller.abort();
  }, [id]);

  const kind =
    artifact !== null
      ? artifactKind(artifact.content_type, artifact.name)
      : null;
  const tooLargeForInline =
    kind !== null &&
    TEXTUAL.has(kind) &&
    artifact !== null &&
    artifact.size > INLINE_TEXT_MAX;

  React.useEffect(() => {
    if (kind === null || !TEXTUAL.has(kind) || tooLargeForInline || error !== null) {
      return;
    }
    const controller = new AbortController();
    fetch(`/${id}`, { signal: controller.signal })
      .then((response) => {
        if (!response.ok) {
          throw new Error(`${response.status} ${response.statusText}`);
        }
        return response.text();
      })
      .then(setTextBody)
      .catch((reason: unknown) => {
        if (!controller.signal.aborted) {
          setError(reason instanceof Error ? reason.message : String(reason));
        }
      });
    return () => controller.abort();
  }, [id, kind, tooLargeForInline, error]);

  const title = artifact?.name ?? id;
  const rawUrl = `/${id}`;
  const downloadName = artifact?.name ?? id;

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
          <Link
            to={`/artifact/${id}`}
            className={cn(buttonVariants({ variant: "outline" }))}
          >
            <Info />
            Details
          </Link>
          <a
            href={rawUrl}
            download={downloadName}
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

      {error === null && artifact === null && (
        <p className="text-sm text-muted-foreground">Loading artifact…</p>
      )}

      {error === null && artifact !== null && kind !== null && (
        <>
          {kind === "html" && (
            // Fallback only: the server serves HTML at /view/{id} directly,
            // so this SPA normally never renders a page. If its decision and
            // `artifactKind` here ever disagree, a full-viewport same-origin
            // iframe to the bytes still shows the page at this URL.
            <iframe
              src={rawUrl}
              title={title}
              className="h-[calc(100svh-9rem)] w-full rounded-md border bg-white"
            />
          )}
          {kind === "image" && (
            <div className="flex justify-center">
              <img
                src={rawUrl}
                alt={title}
                className="max-h-[calc(100svh-9rem)] w-auto rounded-md"
              />
            </div>
          )}
          {kind === "video" && (
            <video
              controls
              preload="metadata"
              src={rawUrl}
              className="max-h-[calc(100svh-9rem)] w-full rounded-md bg-black"
            />
          )}
          {kind === "audio" && (
            <div className="mx-auto w-full max-w-2xl py-10">
              <audio controls src={rawUrl} className="w-full" />
            </div>
          )}
          {TEXTUAL.has(kind) && tooLargeForInline && (
            <p className="py-8 text-center text-sm text-muted-foreground">
              {formatSize(artifact.size)} of text — too large to show inline;
              download it instead.
            </p>
          )}
          {kind === "markdown" && !tooLargeForInline && (
            <Card>
              <CardContent className="py-6">
                {textBody === null ? (
                  <p className="text-sm text-muted-foreground">Loading…</p>
                ) : (
                  <MarkdownView
                    source={textBody}
                    className="mx-auto max-w-3xl leading-7"
                  />
                )}
              </CardContent>
            </Card>
          )}
          {kind === "latex" && !tooLargeForInline && (
            <Card>
              <CardContent className="py-6">
                {textBody === null ? (
                  <p className="text-sm text-muted-foreground">Loading…</p>
                ) : (
                  <MarkdownView
                    source={texToMarkdown(textBody)}
                    className="mx-auto max-w-3xl leading-7"
                  />
                )}
              </CardContent>
            </Card>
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
                download={downloadName}
                className={cn(buttonVariants())}
              >
                <FileDown />
                Download
              </a>
            </div>
          )}
        </>
      )}
    </main>
  );
}
