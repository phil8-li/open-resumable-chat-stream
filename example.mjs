import { encode, reader } from "@phil8-li/open-resumable-chat-stream"
const input = reader({ stream: "news", afterSequence: 0 }, (data) => String(data))
const show = (frame) => console.log(frame.data)
input.push(encode({ stream: "news", sequence: 1, data: "Hello 🌍" }), show)
input.finish(show)
console.log(input.cursor())
