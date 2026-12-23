import * as Predicate from "effect/Predicate";

import type { Address, Email, Options, SendEvidence } from "./contracts.js";

/** The bare address; a display name never identifies a recipient. */
export const addressOf = (address: Address) =>
  Predicate.isString(address) ? address : address.email;

/** Recipient identity; the envelope keeps its own spelling. */
export const recipientKey = (recipient: string) =>
  recipient.trim().toLowerCase();

/** Every distinct recipient of one Email, in normalized spelling. */
export const recipientsOf = (email: Email): readonly string[] => [
  ...new Set(
    [...(email.to ?? []), ...(email.cc ?? []), ...(email.bcc ?? [])].map(
      (address) => recipientKey(addressOf(address)),
    ),
  ),
];

// Names no public mail server may ever hold: RFC 2606, 6761, 6762, 7686, 9476
// and ICANN's private-use `internal`.
const reservedTopLevel = new Set([
  "alt",
  "arpa",
  "example",
  "internal",
  "invalid",
  "local",
  "localhost",
  "onion",
  "test",
]);
const reservedDomain = /(?:^|\.)example\.(?:com|net|org)$/u;

const isReserved = (recipient: string) => {
  const domain = recipient
    .slice(recipient.lastIndexOf("@") + 1)
    .replace(/[>\s.]+$/u, "");
  const labels = domain.split(".");
  return (
    labels.length < 2 ||
    reservedTopLevel.has(labels.at(-1) ?? "") ||
    reservedDomain.test(domain)
  );
};

/**
 * Refuse mail to reserved and test domains before `transport` sees it. Such an
 * address can only bounce, and suppliers suspend accounts that bounce. Every
 * supplier transport in this package already does this; wrap your own with it.
 */
export const refuseReservedRecipients =
  (transport: Options["transport"]): Options["transport"] =>
  (email) =>
    recipientsOf(email).some(isReserved)
      ? Promise.resolve<SendEvidence>({
          kind: "provider_rejected",
          code: "E_RECIPIENT_NOT_ALLOWED",
          class: "permanent",
        })
      : transport(email);
