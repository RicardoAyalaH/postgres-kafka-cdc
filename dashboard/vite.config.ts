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
    proxy: { '/events': 'http://127.0.0.1:8787' },
    // The app imports pure modules from the root package's src/ (timelines, latency).
    fs: { allow: ['.', '../src'] },
  },
});
