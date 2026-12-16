// Shared by the virtual shell, Hand and Container. Only the isolated runner interprets
// project configuration. No project string is interpolated into a shell command.
export function nativeCommand(command: string) {
  if (command === "cargo test")
    return { image: "rust:1-slim", argv: ["cargo", "test", "--offline"] };
  if (command === "node --test") return { image: "node:24-slim", argv: ["node", "--test"] };
  const task = /^t3 run ([A-Za-z][\w-]{0,63})$/.exec(command)?.[1];
  if (task || command === "python -m pytest")
    return {
      image: "t3-python:3.13-duckdb1.5.2-v2",
      argv: ["/opt/python/t3-python", ...(task ? [task] : [])],
    };
}
