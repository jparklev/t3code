// Shared with the client settings form; keep schema code browser-safe.
import { CustomModelSetting } from "@t3tools/contracts/model";
import { makeBinaryPathSetting, makeProviderSettingsSchema } from "@t3tools/contracts/settings";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export const PiSettings = makeProviderSettingsSchema(
  {
    enabled: Schema.Boolean.pipe(
      Schema.withDecodingDefault(Effect.succeed(false)),
      Schema.annotateKey({ providerSettingsForm: { hidden: true } }),
    ),
    binaryPath: makeBinaryPathSetting("pi").pipe(
      Schema.annotateKey({
        title: "Command",
        description: "Program to run, as a name or a full path.",
        providerSettingsForm: { placeholder: "pi", clearWhenEmpty: "omit" },
      }),
    ),
    launchArgs: Schema.String.pipe(
      Schema.withDecodingDefault(Effect.succeed("")),
      Schema.annotateKey({
        title: "Launch arguments",
        description: "Extra arguments for pi --mode rpc.",
        providerSettingsForm: { clearWhenEmpty: "omit" },
      }),
    ),
    tempo: Schema.optionalKey(
      Schema.Boolean.pipe(
        Schema.annotateKey({
          providerSettingsForm: { control: "switch", signIn: true },
          title: "Direct Tempo payments (experimental)",
          description:
            "Use Pi with DeepSeek via OpenRouter. Sign-in registers a one-hour key with limits of 0.006 pathUSD for fees and 0.01 MACH for deposits. Set the thread budget and output limit in the model picker.",
        }),
      ),
    ),
    customModels: Schema.Array(CustomModelSetting).pipe(
      Schema.withDecodingDefault(Effect.succeed([])),
      Schema.annotateKey({ providerSettingsForm: { hidden: true } }),
    ),
  },
  {
    order: ["tempo", "binaryPath", "launchArgs"],
  },
);
export type PiSettings = typeof PiSettings.Type;
