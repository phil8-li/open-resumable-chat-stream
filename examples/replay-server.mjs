import { createServer } from 'node:http'
import { pathToFileURL } from 'node:url'
import { encode } from '../dist/index.js'

// Synthetic loopback fixture without any authorization check. Never expose this route without checking the caller.
// ?drop=N closes the socket after N complete frames.
export function replayServer() {
  const log = Array.from({ length: 10 }, (_, i) => encode({
    stream: 'news', sequence: i + 1, cursor: (i + 1) * 3, data: `Message ${i + 1} 🌍`,
  }))
  return createServer((request, response) => {
    const { searchParams } = new URL(request.url, 'http://localhost')
    const after = Number(searchParams.get('after'))
    const drop = Number(searchParams.get('drop'))
    if (![after, drop].every(n => Number.isSafeInteger(n) && n >= 0)) {
      response.writeHead(400).end('Expected nonnegative integers')
      return
    }
    const remaining = log.slice(after)
    response.writeHead(200, { 'Content-Type': 'application/x-ndjson' })
    if (drop && drop < remaining.length) {
      // Omit the terminating HTTP chunk, cutting the next frame in half.
      const partial = remaining[drop].subarray(0, remaining[drop].length / 2)
      const socket = response.socket
      response.write(Buffer.concat([...remaining.slice(0, drop), partial]), () => socket.end())
    } else {
      response.end(Buffer.concat(remaining))
    }
  })
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  replayServer().listen(8080, '127.0.0.1', () => console.log('http://127.0.0.1:8080/?after=0&drop=3'))
}
