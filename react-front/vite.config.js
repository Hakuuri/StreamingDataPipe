import { defineConfig, loadEnv } from 'vite'
import react from '@vitejs/plugin-react'

// https://vite.dev/config/
export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), '')
  const backendUrl = env.VITE_BACKEND_URL || 'http://fastapi-backend:8000'

  return {
    plugins: [react()],
    server: {
      proxy: {
        '/ask_question_on_pdf': {
          target: backendUrl,
          changeOrigin: true,
        },
      },
    },
  }
})
