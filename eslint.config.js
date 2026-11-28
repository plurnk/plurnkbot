import { defineConfig } from "eslint/config";
import js from "@eslint/js";
import globals from "globals";

// {§plurnkbot-runner} Gate JavaScript authoring boundaries at lint time.
export default defineConfig(
    {
        ignores: [
            "dist/**",
            "data/**",
            "node_modules/**",
            "**/*.ts",
            "**/*.d.ts",
        ],
    },
    {
        files: ["**/*.{js,mjs}"],
        extends: [js.configs.recommended],
        linterOptions: { reportUnusedDisableDirectives: "error" },
        rules: {
            "no-var": "error",
            "prefer-const": "error",
            "no-throw-literal": "error",
            "eqeqeq": ["error", "always", { null: "ignore" }],
            "no-unused-vars": [
                "error",
                { argsIgnorePattern: "^_", caughtErrors: "all", ignoreRestSiblings: true },
            ],
        },
    },
    {
        files: ["*.js"],
        languageOptions: { globals: globals.nodeBuiltin },
    },
);
