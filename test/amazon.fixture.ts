import { execFileSync } from "node:child_process";
import {
  createHash,
  createHmac,
  createSign,
  X509Certificate,
} from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import {
  createServer,
  type IncomingMessage,
  type ServerResponse,
} from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import * as Schema from "effect/Schema";

/** Not real credentials: the ones AWS prints in its own signing examples. */
export const fakeKey = {
  accessKeyId: "AKIDEXAMPLE",
  secretAccessKey: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
};
export const region = "us-east-1";
export const topicArn = `arn:aws:sns:${region}:123456789012:email-events`;
export const certificatePath =
  "/SimpleNotificationService-0123456789abcdef0123456789abcdef.pem";
const certificateUrl = `https://sns.${region}.amazonaws.com${certificatePath}`;

const decodeJson = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.Unknown),
);
// Kept from the start: a test may put this fake in the place of `fetch`.
const networkFetch = globalThis.fetch;
const Port = Schema.Struct({ port: Schema.Number });
const portOf = Schema.decodeUnknownSync(Port);

export type Reply = Readonly<{
  status: number;
  body: string;
  errorType?: string;
  /** Close the socket after the request was read: the answer is lost. */
  hangUp?: boolean;
}>;

/** What one captured SendEmail asked for. */
export type SesCall = Readonly<{
  host: string;
  headers: Record<string, string>;
  body: unknown;
}>;

const sha256 = (value: string) =>
  createHash("sha256").update(value).digest("hex");
const hmac = (key: string | Buffer, value: string) =>
  createHmac("sha256", key).update(value).digest();

/** SigV4 recomputed from the AWS documentation, independent of the signer used. */
function signatureHolds(
  request: IncomingMessage,
  host: string,
  payload: string,
) {
  const authorization = request.headers.authorization ?? "";
  const match =
    /^AWS4-HMAC-SHA256 Credential=([^/]+)\/(\d{8})\/([^/]+)\/([^/]+)\/aws4_request, SignedHeaders=([^,]+), Signature=([0-9a-f]{64})$/u.exec(
      authorization,
    );
  if (match === null) return false;
  const [, access, date = "", inRegion = "", service = "", signed = "", given] =
    match;
  if (access !== fakeKey.accessKeyId || inRegion !== region) return false;
  if (service !== "ses") return false;
  const names = signed.split(";");
  const canonical = [
    request.method,
    request.url,
    "",
    ...names.map(
      (name) =>
        `${name}:${name === "host" ? host : String(request.headers[name])}`,
    ),
    "",
    signed,
    sha256(payload),
  ].join("\n");
  const stamp = String(request.headers["x-amz-date"]);
  const scope = `${date}/${inRegion}/${service}/aws4_request`;
  const toSign = ["AWS4-HMAC-SHA256", stamp, scope, sha256(canonical)].join(
    "\n",
  );
  const key = [date, inRegion, service, "aws4_request"].reduce<string | Buffer>(
    (previous, value) => hmac(previous, value),
    `AWS4${fakeKey.secretAccessKey}`,
  );
  return hmac(key, toSign).toString("hex") === given;
}

/** The documented SES v2 error shape. */
export const sesError = (
  status: number,
  errorType: string,
  message: string,
): Reply => ({ status, errorType, body: JSON.stringify({ message }) });

/**
 * A local HTTP server that answers as Amazon SES and SNS document. `fetch`
 * carries the package's HTTPS calls to it and refuses every other host, so no
 * test can reach Amazon.
 */
export async function fakeAmazon() {
  const directory = mkdtempSync(join(tmpdir(), "carrier-amazon-"));
  const identity = (name: string) => {
    execFileSync(
      "openssl",
      [
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "2",
        "-subj",
        "/CN=sns.amazonaws.com",
        "-keyout",
        join(directory, `${name}.key`),
        "-out",
        join(directory, `${name}.pem`),
      ],
      { stdio: "ignore", timeout: 20_000 },
    );
    return {
      key: readFileSync(join(directory, `${name}.key`), "utf8"),
      certificate: readFileSync(join(directory, `${name}.pem`), "utf8"),
    };
  };
  const amazon = identity("amazon");
  const stranger = identity("stranger");
  const calls: SesCall[] = [];
  const replies: Reply[] = [];
  const confirmations: string[] = [];
  const requested: string[] = [];
  const state = { certificateStatus: 200 };

  const ses = (request: IncomingMessage, host: string, payload: string) => {
    if (!signatureHolds(request, host, payload))
      return sesError(
        403,
        "SignatureDoesNotMatch",
        "The request signature we calculated does not match the signature you provided.",
      );
    calls.push({
      host,
      headers: Object.fromEntries(
        Object.entries(request.headers).map(([name, value]) => [
          name,
          String(value),
        ]),
      ),
      body: decodeJson(payload),
    });
    return (
      replies.shift() ?? {
        status: 200,
        body: JSON.stringify({ MessageId: `ses-${String(calls.length)}` }),
      }
    );
  };
  const answer = (
    request: IncomingMessage,
    response: ServerResponse,
    payload: string,
  ) => {
    const host = String(request.headers["x-fake-host"]);
    const url = new URL(request.url ?? "/", `https://${host}`);
    let reply: Reply = { status: 404, body: "" };
    if (
      host === `email.${region}.amazonaws.com` &&
      request.method === "POST" &&
      url.pathname === "/v2/email/outbound-emails"
    )
      reply = ses(request, host, payload);
    else if (host === `sns.${region}.amazonaws.com`) {
      if (url.pathname === certificatePath)
        reply = {
          status: state.certificateStatus,
          body: amazon.certificate,
        };
      else if (url.searchParams.get("Action") === "ConfirmSubscription") {
        confirmations.push(url.search);
        reply = { status: 200, body: "<ConfirmSubscriptionResponse/>" };
      }
    }
    if (reply.hangUp === true) {
      response.destroy();
      return;
    }
    response.writeHead(reply.status, {
      "content-type": "application/json",
      ...(reply.errorType !== undefined && {
        "x-amzn-errortype": reply.errorType,
      }),
    });
    response.end(reply.body);
  };
  const server = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on("data", (chunk: Buffer) => chunks.push(chunk));
    request.on("end", () => {
      answer(request, response, Buffer.concat(chunks).toString("utf8"));
    });
  });
  await new Promise<void>((resolve) => {
    server.listen(0, "127.0.0.1", resolve);
  });
  const { port } = portOf(server.address());

  const envelope = (
    message: string,
    changes: Record<string, string> = {},
    signer: "amazon" | "stranger" = "amazon",
  ) => {
    const type = changes.Type ?? "Notification";
    const fields = new Map(
      Object.entries({
        Type: type,
        MessageId: "22b80b92-fdea-4c2c-8f9d-bdfb0c7bf324",
        TopicArn: topicArn,
        Message: message,
        Timestamp: new Date().toISOString(),
        ...(type !== "Notification" && {
          Token: "2336412f37f",
          SubscribeURL: "https://attacker.dev/?Action=ConfirmSubscription",
        }),
        ...changes,
      }),
    );
    const signedNames =
      type === "Notification"
        ? ["Message", "MessageId", "Subject", "Timestamp", "TopicArn", "Type"]
        : [
            "Message",
            "MessageId",
            "SubscribeURL",
            "Timestamp",
            "Token",
            "TopicArn",
            "Type",
          ];
    const toSign = signedNames
      .filter((name) => fields.has(name))
      .map((name) => `${name}\n${fields.get(name) ?? ""}\n`)
      .join("");
    const key = signer === "amazon" ? amazon.key : stranger.key;
    return {
      SignatureVersion: "2",
      Signature: createSign("RSA-SHA256").update(toSign).sign(key, "base64"),
      SigningCertURL: certificateUrl,
      UnsubscribeURL: `https://sns.${region}.amazonaws.com/?Action=Unsubscribe`,
      ...Object.fromEntries(fields),
    };
  };

  return {
    calls,
    replies,
    confirmations,
    requested,
    state,
    envelope,
    subject: new X509Certificate(amazon.certificate).subject,
    fetch: (url: string, init: RequestInit) => {
      requested.push(url);
      const target = new URL(url);
      if (!target.host.endsWith(".amazonaws.com"))
        return Promise.reject(new Error(`Unexpected host ${target.host}`));
      const headers = new Headers(init.headers);
      headers.set("x-fake-host", target.host);
      return networkFetch(
        `http://127.0.0.1:${String(port)}${target.pathname}${target.search}`,
        { ...init, headers },
      );
    },
    close: async () => {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
      rmSync(directory, { recursive: true, force: true });
    },
  };
}
export type FakeAmazon = Awaited<ReturnType<typeof fakeAmazon>>;

const mail = (messageId: string, destination: readonly string[]) => ({
  timestamp: "2026-12-22T10:00:00.000Z",
  source: "noreply@sender-domain.dev",
  sourceArn: `arn:aws:ses:${region}:123456789012:identity/sender-domain.dev`,
  sendingAccountId: "123456789012",
  messageId,
  destination,
  headersTruncated: false,
  headers: [{ name: "To", value: destination.join(", ") }],
  commonHeaders: { to: destination, messageId, subject: "Hello" },
  tags: { "ses:configuration-set": ["transactional"] },
});

/** The bounce record in Amazon's event publishing examples. */
export const bounceEvent = (
  options: Readonly<{
    id: string;
    to: readonly string[];
    bounced?: readonly string[];
    type?: string;
    subType?: string;
  }>,
) =>
  JSON.stringify({
    eventType: "Bounce",
    bounce: {
      feedbackId: options.id,
      bounceType: options.type ?? "Permanent",
      bounceSubType: options.subType ?? "General",
      bouncedRecipients: (options.bounced ?? options.to).map(
        (emailAddress) => ({
          emailAddress,
          action: "failed",
          status: "5.1.1",
          diagnosticCode: "smtp; 550 5.1.1 user unknown",
        }),
      ),
      timestamp: "2026-12-22T10:00:01.000Z",
      reportingMTA: "dns; mta.example.com",
    },
    mail: mail(`mail-${options.id}`, options.to),
  });

/** The complaint record in Amazon's event publishing examples. */
export const complaintEvent = (
  options: Readonly<{
    id: string;
    to: readonly string[];
    complained?: readonly string[];
    feedbackType?: string | null;
    subType?: string | null;
  }>,
) =>
  JSON.stringify({
    eventType: "Complaint",
    complaint: {
      complainedRecipients: (options.complained ?? options.to).map(
        (emailAddress) => ({ emailAddress }),
      ),
      timestamp: "2026-12-22T10:00:01.000Z",
      feedbackId: options.id,
      complaintSubType: options.subType ?? null,
      complaintFeedbackType: options.feedbackType ?? "abuse",
      userAgent: "Mailbox-Feedback-Loop/1.0",
      arrivalDate: "2026-12-22T10:00:00.000Z",
    },
    mail: mail(`mail-${options.id}`, options.to),
  });
