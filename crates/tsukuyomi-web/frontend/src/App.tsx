import { Badge } from "@/components/ui/badge";
import { buttonVariants } from "@/components/ui/button";
import {
  Card,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card";
import { cn } from "@/lib/utils";
import { ArtifactList } from "@/pages/ArtifactList";
import { ArtifactMeta } from "@/pages/ArtifactMeta";
import { ArtifactView } from "@/pages/ArtifactView";
import { Link, usePathname } from "@/router";

const VIEW_ROUTE = /^\/view\/([0-9a-fA-F]{16})$/;
const META_ROUTE = /^\/artifact\/([0-9a-fA-F]{16})$/;
const RAW_ROUTE = /^\/([0-9a-fA-F]{16})$/;

/**
 * The shell, in the old pots page's spirit: a bar with the mark and where you
 * are, then the page. The routes are the list (`/`), the display
 * (`/view/{id}` — the artifact itself, no summary; the server serves HTML
 * there directly and never loads this shell for it) and the metadata
 * (`/artifact/{id}`). The raw bytes live at `/{id}` on the server, so a bare
 * `/{id}` path reaching this shell (it should not: the server answers it)
 * points straight at them.
 */
export function App() {
  const pathname = usePathname();
  const view = VIEW_ROUTE.exec(pathname);
  const meta = META_ROUTE.exec(pathname);
  const raw = RAW_ROUTE.exec(pathname);

  return (
    <div className="min-h-svh">
      <header className="border-b">
        <div className="mx-auto flex h-14 w-full max-w-6xl items-center gap-3 px-4">
          <Link to="/" className="font-semibold tracking-tight">
            tsukuyomi
          </Link>
          <h1 className="text-sm text-muted-foreground">
            {meta ? "artifact details" : view ? "artifact" : "artifacts"}
          </h1>
          <span className="ml-auto flex items-center gap-2">
            <Badge variant="outline" className="hidden sm:inline-flex">
              read-only
            </Badge>
            <Badge variant="secondary">web</Badge>
          </span>
        </div>
      </header>

      {pathname === "/" ? (
        <ArtifactList />
      ) : view ? (
        <ArtifactView id={view[1].toLowerCase()} />
      ) : meta ? (
        <ArtifactMeta id={meta[1].toLowerCase()} />
      ) : raw ? (
        <main className="mx-auto w-full max-w-5xl px-4 py-6">
          <Card>
            <CardHeader>
              <CardTitle>Raw artifact bytes</CardTitle>
              <CardDescription>
                <a
                  href={`/${raw[1]}`}
                  className={cn(buttonVariants({ variant: "link" }), "px-0")}
                >
                  /{raw[1].toLowerCase()}
                </a>{" "}
                is the artifact itself; this page is its viewer.
              </CardDescription>
            </CardHeader>
          </Card>
        </main>
      ) : (
        <main className="mx-auto w-full max-w-5xl px-4 py-6">
          <Card>
            <CardHeader>
              <CardTitle>Nothing here</CardTitle>
              <CardDescription>
                <Link
                  to="/"
                  className={cn(buttonVariants({ variant: "link" }), "px-0")}
                >
                  Back to the artifacts
                </Link>
              </CardDescription>
            </CardHeader>
          </Card>
        </main>
      )}
    </div>
  );
}
