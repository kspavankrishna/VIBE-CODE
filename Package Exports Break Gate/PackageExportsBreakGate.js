import process from "node:process";

export const argv = () => process.argv.slice(2);

export const writeStdout = (text) => () => {
  process.stdout.write(text);
};

export const writeStderr = (text) => () => {
  process.stderr.write(text);
};

export const exitWith = (code) => () => {
  process.exitCode = code;
};
