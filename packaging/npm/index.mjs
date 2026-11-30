// Browser and bundler entry. Node resolves the disk-loading entry instead.
import sqlite3InitModule from './sqlite3-bundler-friendly.mjs';

export default sqlite3InitModule;
export { sqlite3InitModule };
