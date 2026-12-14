import * as React from "react";
import { FileDown, Info, Search } from "lucide-react";

import {
  type Artifact,
  formatKept,
  formatSize,
  listArtifacts,
} from "@/api";
import { Badge } from "@/components/ui/badge";
import { Button, buttonVariants } from "@/components/ui/button";
import { Card, CardContent, CardHeader, CardTitle } from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table";
import { cn } from "@/lib/utils";
import { Link } from "@/router";

const LIST_LIMIT = 100;

/**
 * The artifact list: newest first, searchable by `?about=` passthrough.
 * Listed artifacts only — the server's `/api/artifacts` already filters
 * (`0031`), so an unlisted artifact simply never arrives here; it stays
 * reachable by its direct links.
 */
export function ArtifactList() {
  const [searchInput, setSearchInput] = React.useState(
    () => new URLSearchParams(window.location.search).get("about") ?? "",
  );
  const [about, setAbout] = React.useState(searchInput);
  const [artifacts, setArtifacts] = React.useState<Artifact[] | null>(null);
  const [error, setError] = React.useState<string | null>(null);
  const [reloads, setReloads] = React.useState(0);

  React.useEffect(() => {
    const controller = new AbortController();
    setArtifacts(null);
    setError(null);
    listArtifacts(about || undefined, LIST_LIMIT, controller.signal)
      .then(setArtifacts)
      .catch((reason: unknown) => {
        if (!controller.signal.aborted) {
          setError(reason instanceof Error ? reason.message : String(reason));
        }
      });
    return () => controller.abort();
  }, [about, reloads]);

  return (
    <main className="mx-auto w-full max-w-6xl space-y-4 px-4 py-6">
      <div className="flex flex-wrap items-center gap-2">
        <h1 className="text-xl font-semibold">Artifacts</h1>
        {artifacts !== null && (
          <Badge variant="secondary">{artifacts.length} shown</Badge>
        )}
        <Badge variant="outline">read-only</Badge>
      </div>

      <form
        className="flex gap-2"
        onSubmit={(event) => {
          event.preventDefault();
          setAbout(searchInput.trim());
        }}
      >
        <Input
          value={searchInput}
          onChange={(event) => setSearchInput(event.target.value)}
          placeholder="Search name or about…"
          aria-label="Search artifacts by name or about"
          className="max-w-md"
        />
        <Button type="submit">
          <Search />
          Search
        </Button>
        {about && (
          <Button
            type="button"
            variant="ghost"
            onClick={() => {
              setSearchInput("");
              setAbout("");
            }}
          >
            Clear
          </Button>
        )}
      </form>

      {error !== null && (
        <Card>
          <CardHeader>
            <CardTitle className="text-destructive">
              The artifact list could not be read
            </CardTitle>
          </CardHeader>
          <CardContent className="space-y-3">
            <p className="text-sm text-muted-foreground">{error}</p>
            <Button variant="outline" onClick={() => setReloads((n) => n + 1)}>
              Try again
            </Button>
          </CardContent>
        </Card>
      )}

      {error === null && artifacts === null && (
        <p className="text-sm text-muted-foreground">Loading artifacts…</p>
      )}

      {artifacts !== null && (
        <Card className="gap-0 py-0">
          <CardContent className="px-0">
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>Name</TableHead>
                  <TableHead>About</TableHead>
                  <TableHead>Size</TableHead>
                  <TableHead>Kept</TableHead>
                  <TableHead>By</TableHead>
                  <TableHead>Source</TableHead>
                  <TableHead>Type</TableHead>
                  <TableHead>
                    <span className="sr-only">Details and raw bytes</span>
                  </TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {artifacts.map((artifact) => (
                  <TableRow key={artifact.id}>
                    <TableCell>
                      {/* A plain anchor, not the SPA Link: at /view/{id} the
                          server serves an HTML artifact itself, and that only
                          happens on a real navigation. */}
                      <a
                        href={`/view/${artifact.id}`}
                        className="font-medium hover:underline"
                      >
                        {artifact.name ?? artifact.id}
                      </a>
                      <div className="font-mono text-xs text-muted-foreground">
                        {artifact.id}
                      </div>
                    </TableCell>
                    <TableCell className="max-w-xs whitespace-normal text-muted-foreground">
                      {artifact.about ?? "—"}
                    </TableCell>
                    <TableCell>{formatSize(artifact.size)}</TableCell>
                    <TableCell className="text-muted-foreground">
                      {formatKept(artifact.kept_at)}
                    </TableCell>
                    <TableCell>{artifact.by ?? "—"}</TableCell>
                    <TableCell className="max-w-48 truncate text-muted-foreground">
                      {artifact.source ?? "—"}
                    </TableCell>
                    <TableCell>
                      <Badge variant="outline">
                        {artifact.content_type ?? "unknown"}
                      </Badge>
                    </TableCell>
                    <TableCell>
                      <span className="flex gap-1">
                        <Link
                          to={`/artifact/${artifact.id}`}
                          className={cn(
                            buttonVariants({ variant: "ghost", size: "sm" }),
                          )}
                          title="Artifact metadata at /artifact/{id}"
                        >
                          <Info />
                          details
                        </Link>
                        <a
                          href={`/${artifact.id}`}
                          className={cn(
                            buttonVariants({ variant: "ghost", size: "sm" }),
                          )}
                          title="The raw bytes at /{id}"
                        >
                          <FileDown />
                          raw
                        </a>
                      </span>
                    </TableCell>
                  </TableRow>
                ))}
                {artifacts.length === 0 && (
                  <TableRow>
                    <TableCell
                      colSpan={8}
                      className="py-6 text-center text-muted-foreground"
                    >
                      No artifacts match.
                    </TableCell>
                  </TableRow>
                )}
              </TableBody>
            </Table>
          </CardContent>
        </Card>
      )}
    </main>
  );
}
