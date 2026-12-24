// The Sentence checker on Cloudflare.
//
// Every request goes to ONE container (the Python app from ../Dockerfile).
// The app has its own login (APP_PASSWORD), so this Worker only forwards.
// The container starts on the first request (about 1-3 seconds) and sleeps
// after 30 minutes with no requests, so we only pay while editors use it.

import { Container, getContainer } from "@cloudflare/containers";

interface Env {
  CHECKER: DurableObjectNamespace<SentenceChecker>;
  // Secrets (npx wrangler secret put …)
  APP_PASSWORD: string;
  SECRET_KEY: string;
  CHECKER_SECRET: string;
  NOTION_TOKEN?: string; // optional: reads tickets, plans, sound keywords and guidelines
  ANTHROPIC_API_KEY?: string; // optional: the "AI check" button
  // Settings (wrangler.jsonc "vars")
  WK_DATA_URL: string;
  CHECKER_WORDS_URL: string;
}

export class SentenceChecker extends Container<Env> {
  defaultPort = 8080;
  sleepAfter = "30m";
  pingEndpoint = "localhost/health"; // the app answers here when it is ready

  constructor(ctx: ConstructorParameters<typeof Container>[0], env: Env) {
    super(ctx, env);
    // The app's settings, given as environment variables (never in the image).
    // The same secret is used to download the WaniKani data and to send the word log.
    this.envVars = {
      APP_PASSWORD: env.APP_PASSWORD,
      SECRET_KEY: env.SECRET_KEY,
      WK_DATA_URL: env.WK_DATA_URL,
      WK_DATA_TOKEN: env.CHECKER_SECRET,
      CHECKER_WORDS_URL: env.CHECKER_WORDS_URL,
      CHECKER_SECRET: env.CHECKER_SECRET,
      NOTION_TOKEN: env.NOTION_TOKEN ?? "",
      ANTHROPIC_API_KEY: env.ANTHROPIC_API_KEY ?? "",
    };
  }
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    return getContainer(env.CHECKER, "main").fetch(request);
  },
} satisfies ExportedHandler<Env>;
