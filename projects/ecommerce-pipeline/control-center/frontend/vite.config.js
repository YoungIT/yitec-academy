import { defineConfig } from "vite";
import react from "@vitejs/plugin-react";

// `npm run dev` gọi API của container đang chạy ở cổng 26500
export default defineConfig({
  plugins: [react()],
  server: { proxy: { "/api": "http://127.0.0.1:26500" } },
});
