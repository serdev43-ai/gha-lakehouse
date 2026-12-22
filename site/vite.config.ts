import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// Relative base: the same build works at https://<user>.github.io/<repo>/ and on localhost.
export default defineConfig({ base: "./", plugins: [react()] });
