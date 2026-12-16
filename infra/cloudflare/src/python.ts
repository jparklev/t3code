import * as Python from "nanocode-ts/cloudflare/python";
import python from "nanocode-ts/python.wasm";

export const { PythonRunner, default: handler } = Python.create({ module: python });

export default handler;
