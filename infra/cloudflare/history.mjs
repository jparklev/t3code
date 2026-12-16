import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

const [, , origin, project, revision, expected] = process.argv;
const { T3_ADMIN } = JSON.parse(
  NodeFS.readFileSync(NodePath.join(NodeOS.homedir(), ".config/t3-cloudflare/admin.json"), "utf8"),
);
if (
  !T3_ADMIN ||
  !origin ||
  new URL(origin).protocol !== "https:" ||
  !/^[a-f0-9-]{36}$/.test(project) ||
  (revision && ![revision, expected].every((value) => /^[a-f0-9]{64}$/.test(value)))
)
  throw new Error("Usage: node history.mjs HTTPS_ORIGIN PROJECT_UUID [RESTORE_SHA CURRENT_SHA]");
const response = await fetch(new URL("/admin/projects/" + project + "/revisions", origin), {
  method: revision ? "POST" : "GET",
  redirect: "error",
  headers: { authorization: "Bearer " + T3_ADMIN, "content-type": "application/json" },
  ...(revision ? { body: JSON.stringify({ revision, expected }) } : {}),
});
if (!response.ok)
  throw new Error(
    "Revision request failed (" +
      response.status +
      "). Check that the project is idle and the current revision matches.",
  );
const { current, revisions } = await response.json();
for (const { recordedAt, revision } of revisions)
  console.log(revision === current ? "*" : " ", new Date(recordedAt).toISOString(), revision);
