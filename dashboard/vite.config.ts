import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
  plugins: [react()],
  server: {
    // Fixed port; fail instead of silently moving to another one if it's taken.
    port: 5180,
    strictPort: true,
    // The browser opens /events on this origin and Vite forwards it to the dashboard
    // server (npm run dashboard-server in the root package), so no CORS is needed.
    //
    // On a proxy error (dashboard server stopped or down), drop the browser's connection.
    // Vite's own handler answers 502 if the response hasn't started, which makes EventSource
    // give up for good, and does nothing if it has, which leaves the stream open with nothing
    // behind it (observed: the browser never reconnected). A dropped connection is a network
    // error to EventSource: it retries every 2 s and resumes with Last-Event-ID.
    proxy: {
      '/events': {
        target: 'http://127.0.0.1:8787',
        configure: (proxy) => proxy.on('error', (_err, _req, res) => res.destroy()),
      },
    },
    // The app imports pure modules from the root package's src/ (timelines, latency).
    fs: { allow: ['.', '../src'] },
  },
});
