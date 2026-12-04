import { defineConfig } from 'vite'
import kafkaDemo from './demo/kafka-ecommerce/vite-demo-plugin.js'

// The Kafka demo API exists only under `pnpm dev`; the static build is unchanged.
export default defineConfig({
  plugins: [kafkaDemo()],
})
