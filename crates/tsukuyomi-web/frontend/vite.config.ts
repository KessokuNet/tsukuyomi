import path from "node:path";
import { fileURLToPath } from "node:url";
import tailwindcss from "@tailwindcss/vite";
import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

const here = path.dirname(fileURLToPath(import.meta.url));

// The build output is embedded in the Rust binary (`frontend/dist`, committed
// built; see `../src/main.rs`), so the paths are the plain filesystem ones:
// assets carry content hashes Vite names itself, and the server answers
// `no-cache` for index.html and an hour for everything under /assets/.
export default defineConfig({
  plugins: [react(), tailwindcss()],
  resolve: {
    alias: {
      "@": path.resolve(here, "./src"),
    },
  },
  build: {
    outDir: "dist",
    emptyOutDir: true,
  },
});
