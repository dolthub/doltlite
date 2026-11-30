// Node loads sqlite3.wasm from disk so it can open the engine without fetch.
import sqlite3InitModule from './sqlite3-node.mjs';

export default sqlite3InitModule;
export { sqlite3InitModule };
