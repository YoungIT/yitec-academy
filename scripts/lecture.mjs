// Live-edit one lecture: `pnpm lecture 01` (matches the folder name prefix). Defaults to the first lecture.
import { spawnSync } from 'node:child_process'
import { readdirSync } from 'node:fs'
import { resolve } from 'node:path'

const root = resolve(import.meta.dirname, '..')
const query = process.argv[2] ?? ''
const folders = readdirSync(resolve(root, 'lectures')).sort()
const match = folders.find((name) => name.startsWith(query))

if (!match) {
  console.error(`No lecture folder starts with "${query}". Available: ${folders.join(', ')}`)
  process.exit(1)
}

// On Windows pnpm is a .cmd shim, which needs a shell; cwd avoids passing the (possibly spaced) path as an argument.
const result = spawnSync('pnpm', ['dev'], {
  cwd: resolve(root, 'lectures', match),
  stdio: 'inherit',
  shell: process.platform === 'win32',
})
if (result.error) {
  console.error(result.error)
  process.exit(1)
}
process.exit(result.status ?? 0)
