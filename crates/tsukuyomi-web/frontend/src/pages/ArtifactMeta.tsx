import * as React from "react";
import { ArrowLeft, Eye, FileDown } from "lucide-react";

import {
  type Artifact,
  formatKept,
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
import { cn } from "@/lib/utils";
import { Link } from "@/router";

/**
 * `/artifact/{id}`: one artifact's metadata — the summary that used to sit
 * above the viewer at `/view/{id}`, now its own page so the display URL can
 * be the artifact itself. Actions: open the display at `/view/{id}` (a plain
 * anchor, not a client-side navigation, so an HTML artifact is served by
 * the server at that URL rather than routed by this shell) and the raw
 * bytes at `/{id}`.
 */
export function ArtifactMeta({ id }: { id: string }) {
  const [artifact, setArtifact] = React.useState<Artifact | null>(null);
  const [error, setError] = React.useState<string | null>(null);

  React.useEffect(() => {
    if (!isArtifactId(id)) {
      setError(`“${id}” is not an artifact id: 16 hex characters.`);
      return;
    }
    const controller = new AbortController();
    setArtifact(null);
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

  const title = artifact?.name ?? id;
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
        {artifact !== null && artifact.visibility !== "listed" && (
          <Badge variant="outline">{artifact.visibility} — link only</Badge>
        )}
        <span className="ml-auto flex gap-2">
          <a href={rawUrl} className={cn(buttonVariants({ variant: "outline" }))}>
            Open raw
          </a>
          <a
            href={rawUrl}
            download={artifact?.name ?? id}
            className={cn(buttonVariants({ variant: "outline" }))}
          >
            <FileDown />
            Download
          </a>
          <a href={`/view/${id}`} className={cn(buttonVariants())}>
            <Eye />
            Open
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

      {error === null && artifact !== null && (
        <Card>
          <CardContent className="space-y-2 text-sm">
            <Row label="Name">{artifact.name ?? "—"}</Row>
            <Row label="About">{artifact.about ?? "—"}</Row>
            <Row label="Size">{formatSize(artifact.size)}</Row>
            <Row label="Type">
              <Badge variant="outline">
                {artifact.content_type ?? "unknown"}
              </Badge>
            </Row>
            <Row label="By">{artifact.by ?? "—"}</Row>
            <Row label="Source">{artifact.source ?? "—"}</Row>
            <Row label="Kept">{formatKept(artifact.kept_at)}</Row>
            <Row label="Visibility">
              {artifact.visibility === "listed"
                ? "listed — in the viewer list"
                : artifact.visibility === "private"
                  ? "private — reserved for owner-only; link only for now"
                  : "unlisted — link only"}
            </Row>
            <Row label="sha256">
              <span className="break-all font-mono text-xs">{artifact.sha256}</span>
            </Row>
          </CardContent>
        </Card>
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
