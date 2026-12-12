import { defineConfig } from "vite";
import tailwindcss from "@tailwindcss/vite";

const target = process.env.FAILURELAB_HOST ?? "http://127.0.0.1:18441";
if (!/^http:\/\/127\.0\.0\.1:\d+$/.test(target)) {
  throw new Error("FAILURELAB_HOST must be an HTTP service on 127.0.0.1");
}

export default defineConfig({
  plugins: [tailwindcss()],
  server: { proxy: { "/dashboard": target, "/tasks": target } },
});
