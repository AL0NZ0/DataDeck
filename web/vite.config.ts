import { defineConfig } from 'vite'
export default defineConfig({
  publicDir: false,
  build: {
    outDir: 'static/app',
    chunkSizeWarningLimit: 850,
  },
})
