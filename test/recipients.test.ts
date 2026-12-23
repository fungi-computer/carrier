import { describe, expect, it } from "vitest";

import { cloudflareEmailTransport } from "../src/cloudflare.js";
import type { Email } from "../src/index.js";

const refused = {
  kind: "provider_rejected",
  code: "E_RECIPIENT_NOT_ALLOWED",
  class: "permanent",
};
const email = (envelope: Pick<Email, "to" | "cc" | "bcc">): Email => ({
  from: "sender@sender-domain.dev",
  subject: "Hello",
  text: "Hello",
  ...envelope,
});

function transport() {
  const calls: unknown[] = [];
  return {
    calls,
    send: cloudflareEmailTransport({
      send: (message) => {
        calls.push(message);
        return Promise.resolve({ messageId: "accepted" });
      },
    }),
  };
}

describe("reserved recipients", () => {
  it.each([
    "journey-1@example.com",
    "a@EXAMPLE.org",
    "a@mail.example.net",
    "a@example.com.",
    "a@service.test",
    "a@service.example",
    "a@nothing.invalid",
    "a@printer.local",
    "a@localhost",
    "a@home.arpa",
    "no-domain",
  ])("refuses %s without asking the supplier", async (recipient) => {
    const { calls, send } = transport();
    expect(await send(email({ to: [recipient] }))).toEqual(refused);
    expect(calls).toEqual([]);
  });

  it("refuses the whole Email when any role names one", async () => {
    const { calls, send } = transport();
    const to = ["person@real-domain.dev"];
    expect(await send(email({ to, cc: ["a@b.test"] }))).toEqual(refused);
    expect(
      await send(email({ to, bcc: [{ email: "a@b.test", name: "B" }] })),
    ).toEqual(refused);
    expect(calls).toEqual([]);
  });

  it.each(["a@notexample.com", "a@example.co", "a@test.dev", "a@contest"])(
    "treats %s by its own domain",
    async (recipient) => {
      const { calls, send } = transport();
      await send(email({ to: [recipient] }));
      expect(calls).toHaveLength(recipient === "a@contest" ? 0 : 1);
    },
  );
});
