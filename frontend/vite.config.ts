import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// The GraphQL API is proxied to the arrowlog-node during local development.
export default defineConfig({
  plugins: [react()],
  server: {
    proxy: {
      "/graphql": "http://localhost:8080",
    },
  },
});
