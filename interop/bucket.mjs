// A bucket on this computer with the calls of S3 that a server and its clients
// make. It keeps the objects in memory, and it checks no signature. It refuses a
// file that does not have its announced checksum.
import { createHash } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";

const etag = (data) => `"${createHash("md5").update(data).digest("hex")}"`;
const checksum = (data) => createHash("sha256").update(data).digest("base64");

/** Starts a bucket with any name. An upload in parts does not work. */
export async function bucket() {
  /** The bytes of each object and the time of its upload, by key. */
  const objects = new Map();
  const put = (key, data) => {
    objects.set(key, { data, time: new Date() });
    return `<ETag>${etag(data)}</ETag>`;
  };
  /** The status, the body and the headers of the answer. */
  function answer(method, key, query, headers, body) {
    if (method === "POST") {
      const keys = [...String(body).matchAll(/<Key>([^<]*)<\/Key>/g)];
      const gone = keys.map(([, key]) => {
        objects.delete(key);
        return `<Deleted><Key>${key}</Key></Deleted>`;
      });
      return [200, `<DeleteResult>${gone.join("")}</DeleteResult>`];
    }
    if (method === "PUT") {
      const from = headers["x-amz-copy-source"];
      if (!from) {
        const announced = headers["x-amz-checksum-sha256"];
        if (announced && announced !== checksum(body))
          return [400, "<Error><Code>BadDigest</Code></Error>"];
        put(key, body);
        return [200, "", { etag: etag(body) }];
      }
      const source = decodeURIComponent(from).replace(/^\/?[^/]*\//, "");
      const found = objects.get(source);
      if (!found) return [404, ""];
      const expected = headers["x-amz-copy-source-if-match"];
      if (expected && expected !== etag(found.data)) return [412, ""];
      const text = put(key, found.data);
      return [200, `<CopyObjectResult>${text}</CopyObjectResult>`];
    }
    if (method === "DELETE") {
      objects.delete(key);
      return [204, ""];
    }
    if (method === "GET" && !key) {
      const found = [...objects]
        .filter(([key]) => key.startsWith(query.get("prefix") ?? ""))
        .map(
          ([key, { data, time }]) =>
            `<Contents><Key>${key}</Key><Size>${data.length}</Size><LastModified>${time.toISOString()}</LastModified><ETag>${etag(data)}</ETag></Contents>`,
        );
      return [
        200,
        `<ListBucketResult><IsTruncated>false</IsTruncated>${found.join("")}</ListBucketResult>`,
      ];
    }
    const found = objects.get(key);
    if (!found) return [404, ""];
    const { data, time } = found;
    const more = {
      etag: etag(data),
      "last-modified": time.toUTCString(),
    };
    if (headers["x-amz-checksum-mode"] === "ENABLED")
      more["x-amz-checksum-sha256"] = checksum(data);
    // What a signed address says about the file.
    for (const name of ["content-type", "content-disposition"]) {
      const value = query.get("response-" + name);
      if (value) more[name] = value;
    }
    const range = headers.range?.match(/^bytes=(\d+)-(\d*)$/);
    if (!range) return [200, data, more];
    const [start, end] = [Number(range[1]), Number(range[2] || Infinity)];
    const last = Math.min(end, data.length - 1);
    more["content-range"] = `bytes ${start}-${last}/${data.length}`;
    return [206, data.subarray(start, last + 1), more];
  }
  const server = createServer(
    { keepAliveTimeout: 0 },
    async (request, response) => {
      const { pathname, searchParams } = new URL(request.url, "http://x");
      // The first part of the path is the name of the bucket.
      const key = decodeURIComponent(pathname).replace(/^\/[^/]*\/?/, "");
      const { method, headers } = request;
      let body;
      try {
        body = Buffer.concat(await Array.fromAsync(request));
      } catch {
        // The server ended in the middle of its upload.
        return;
      }
      const found = answer(method, key, searchParams, headers, body);
      const [status, text, more] = found;
      const data = Buffer.from(text);
      const length = { "content-length": data.length };
      if (status !== 204) Object.assign(length, more);
      response.writeHead(status, status === 204 ? {} : length).end(data);
    },
  );
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  return {
    /** The variables of a server that keeps its files here. */
    env: {
      AWS_ENDPOINT: `http://127.0.0.1:${server.address().port}`,
      AWS_REGION: "us-east-1",
      AWS_ACCESS_KEY_ID: "local",
      AWS_SECRET_ACCESS_KEY: "test",
      AWS_ALLOW_HTTP: "true",
    },
    close() {
      server.closeAllConnections();
      server.close();
    },
  };
}
