// @ts-check
import js from "@eslint/js";
import { defineConfig, globalIgnores } from "eslint/config";
import globals from "globals";
import tseslint from "typescript-eslint";

export default defineConfig([
  globalIgnores(["**/dist/", "**/node_modules/", "laporan/", ".code-review-graph/"]),
  js.configs.recommended,
  tseslint.configs.recommended,
  {
    languageOptions: {
      ecmaVersion: 2024,
      sourceType: "module",
      globals: globals.node,
    },
    rules: {
      // Design constraint D5: manual instrumentation only. Context propagation
      // must be done explicitly with propagation.inject()/extract().
      "no-restricted-imports": [
        "error",
        {
          patterns: [
            {
              group: [
                "@opentelemetry/auto-instrumentations-*",
                "@opentelemetry/instrumentation",
                "@opentelemetry/instrumentation-*",
              ],
              message: "Automatic instrumentation is not allowed (design decision D5).",
            },
          ],
        },
      ],
      "@typescript-eslint/no-unused-vars": ["error", { argsIgnorePattern: "^_" }],
    },
  },
]);
