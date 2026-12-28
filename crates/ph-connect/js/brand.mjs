// The name, images and web app manifest of a site, with the file names of the
// TypeScript build. That build skips an image it cannot use and prints a
// warning. This one stops and names the setting.
import { once } from "./changes.mjs";
import { copyFileSync, existsSync, mkdirSync, readFileSync } from "node:fs";
import { dirname, extname, join, resolve } from "node:path";
import {
  DEFAULT_CONNECT_CONFIG,
  PWA_FILE_HANDLER_ACTION,
  mapBackgroundImages,
  mergeManifest,
} from "@powerhousedao/shared/connect";
import {
  APP_ICON_VARIANT_SIZES,
  BACKGROUND_MAX_BYTES,
  PWA_ICON_VARIANT_SIZES,
  UI_ICON_MAX_BYTES,
  iconVariantPath,
  imageMimeType,
  isPassthroughImageRef,
  resolveImageRef,
} from "@powerhousedao/shared/connect/image-ref";

const square = (name, size, more) => ({
  src: name + ".png",
  sizes: size + "x" + size,
  type: "image/png",
  ...more,
});
// Upstream: builder-tools/connect-utils/vite-plugins/pwa.ts, BASE_MANIFEST.
const base = {
  name: "Powerhouse Connect",
  short_name: "Connect",
  description:
    "A navigation, collaboration and reporting tool for decentralised and open organisations.",
  theme_color: "#ffffff",
  background_color: "#ffffff",
  display: "standalone",
  start_url: ".",
  scope: ".",
  icons: [
    square("pwa-192x192", 192),
    square("pwa-512x512", 512),
    square("pwa-512x512-maskable", 512, { purpose: "maskable" }),
  ],
  file_handlers: [
    {
      action: PWA_FILE_HANDLER_ACTION,
      accept: {
        "application/vnd.powerhouse.document+zip": [".phd"],
        "application/vnd.powerhouse.document-model+zip": [".phdm"],
      },
      icons: [
        square("document-icon-192x192", 192),
        square("document-icon-512x512", 512),
      ],
    },
  ],
  launch_handler: { client_mode: "focus-existing" },
};
// The files of Connect that a site can refer to. A shell archive has them too.
export const defaultIcons = [
  "icon.ico",
  ...[...base.icons, ...base.file_handlers[0].icons].map((icon) => icon.src),
];
const GENERIC_PLUGIN = "@powerhousedao/connect/plugins/generic";

const escape = (text) =>
  text
    .replaceAll("&", "&amp;")
    .replaceAll('"', "&quot;")
    .replaceAll("<", "&lt;");

function pngSize(file) {
  const bytes = readFileSync(file);
  if (bytes.length < 24 || bytes.toString("latin1", 1, 4) !== "PNG")
    throw Error("connect.branding.icon: " + file + " is not a PNG image");
  return [bytes.readUInt32BE(16), bytes.readUInt32BE(20)];
}

/** Changes `config` to what the page reads. Returns the manifest, the changes
 * to the page and the copy of the images to the site. */
export function brand({ project, config, assets, path }) {
  const { connect } = config;
  const branding = { ...DEFAULT_CONNECT_CONFIG.branding };
  for (const [key, value] of Object.entries(connect.branding ?? {}))
    if (value !== null) branding[key] = value;
  const file = (key, ref) => {
    if (isPassthroughImageRef(ref))
      throw Error(key + ": use a file of the project here, not the URL " + ref);
    const found = resolve(project, ref);
    if (!existsSync(found)) throw Error(key + ": file not found: " + ref);
    if (!imageMimeType(found))
      throw Error(key + ": unsupported image type: " + ref);
    return found;
  };
  const embed = (key, ref, maxBytes) =>
    resolveImageRef(project, ref, {
      maxBytes,
      warn: (reason) => {
        throw Error(key + ": " + reason.replace("[branding] ", ""));
      },
    });
  const images = new Map();
  const emit = (name, from) => {
    images.set(name, from);
    return name;
  };
  const head = [];
  const manifest = structuredClone(base);

  branding.appName =
    branding.appName.trim() || DEFAULT_CONNECT_CONFIG.branding.appName;
  if (branding.appName !== DEFAULT_CONNECT_CONFIG.branding.appName) {
    manifest.name = manifest.short_name = branding.appName;
    delete manifest.description;
  }

  const favicons = [];
  const { icon } = branding;
  const iconKey = "connect.branding.icon";
  if (icon && isPassthroughImageRef(icon)) {
    console.error(
      "warning: " +
        iconKey +
        " is a URL, so it changes only the logo in the page. Use a file of the project to change the tab icon and the installed app",
    );
  } else if (icon) {
    const master = file(iconKey, icon);
    const type = extname(master).toLowerCase();
    if (type === ".svg") {
      const svg = { sizes: "any", type: imageMimeType(master) };
      manifest.icons = [{ src: emit("pwa-app.svg", master), ...svg }];
      favicons.push({ src: emit("favicon.svg", master), ...svg });
    } else if (type === ".png") {
      const icons = new Map();
      for (const ref of [
        ...PWA_ICON_VARIANT_SIZES.map((n) => iconVariantPath(project, icon, n)),
        icon,
      ]) {
        if (!ref) continue;
        const from = resolve(project, ref);
        const sizes = pngSize(from).join("x");
        if (icons.has(sizes)) continue;
        const src = emit("pwa-app-" + sizes + ".png", from);
        icons.set(sizes, { src, sizes, type: "image/png" });
      }
      manifest.icons = [...icons.values()];
      for (const size of APP_ICON_VARIANT_SIZES) {
        const variant = iconVariantPath(project, icon, size);
        if (!variant) continue;
        const sizes = size + "x" + size;
        const src = emit(
          "favicon-" + sizes + ".png",
          resolve(project, variant),
        );
        favicons.push({ src, sizes, type: "image/png" });
      }
      if (!favicons.length && !branding.favicon)
        console.error(
          "warning: " +
            iconKey +
            " has no _16x16, _32x32 or _64x64 file next to it, so the tab icon of Connect stays",
        );
    } else throw Error(iconKey + ": use a PNG or SVG file");
    const touch = manifest.icons.find((i) => parseInt(i.sizes) >= 180);
    if (touch)
      head.push(`<link rel="apple-touch-icon" href="${path}${touch.src}"/>`);
  }
  if (branding.favicon) {
    const key = "connect.branding.favicon";
    const from = file(key, branding.favicon);
    const type = extname(from).toLowerCase();
    if (![".ico", ".svg", ".png"].includes(type))
      throw Error(key + ": use an .ico, .svg or .png file");
    favicons.length = 0;
    favicons.push({
      src: emit("icon" + type, from),
      type: imageMimeType(from),
    });
  }
  if (branding.loader) {
    const key = "connect.branding.loader";
    const { src, animation, size } =
      typeof branding.loader === "string"
        ? { src: branding.loader }
        : branding.loader;
    const from = file(key, src);
    const name = emit("ph-loader" + extname(from).toLowerCase(), from);
    // The page resolves a relative address against its route.
    head.push(
      `<meta name="ph-loader" content="${path}${name}" data-animation="${animation ?? "pulse"}" data-size="${size ?? 96}"/>`,
    );
  }
  connect.branding = {
    appName: branding.appName,
    icon: icon
      ? embed(
          iconKey,
          iconVariantPath(project, icon, 64) ?? icon,
          UI_ICON_MAX_BYTES,
        )
      : null,
    loader: null,
  };

  const background = (key, value) => {
    const one = (ref) => embed(key, ref, BACKGROUND_MAX_BYTES);
    if (!value) return null;
    return typeof value === "string"
      ? one(value)
      : mapBackgroundImages(value, one);
  };
  const explorer = (key, icons) => {
    if (!icons) return null;
    const one = (name, ref) => embed(key + "." + name, ref, UI_ICON_MAX_BYTES);
    const { documents, ...rest } = icons;
    const result = {};
    for (const [name, ref] of Object.entries(rest))
      if (ref) result[name] = one(name, ref);
    if (documents) {
      result.documents = {};
      for (const [type, ref] of Object.entries(documents))
        result.documents[type] = one("documents", ref);
    }
    return result;
  };
  if (connect.home?.background)
    connect.home.background = background(
      "connect.home.background",
      connect.home.background,
    );
  if (connect.drives?.icons)
    connect.drives.icons = explorer(
      "connect.drives.icons",
      connect.drives.icons,
    );
  for (const { module, config: options } of connect.composition ?? []) {
    if (module !== GENERIC_PLUGIN || !options) continue;
    const key = "connect.composition " + module;
    if (options.homeBackground)
      options.homeBackground = background(key, options.homeBackground);
    if (options.icons) options.icons = explorer(key, options.icons);
  }

  const merged = mergeManifest(manifest, connect.pwa?.manifest, {
    scalarPolicy: "fragment-wins",
  });
  for (const { src } of [
    ...merged.icons,
    ...merged.file_handlers.flatMap((handler) => handler.icons ?? []),
  ]) {
    if (isPassthroughImageRef(src)) continue;
    const name = src.replace(/^\.?\//, "");
    if (images.has(name)) continue;
    const from = [
      join(project, "public", name),
      join(project, name),
      ...(defaultIcons.includes(name) ? [join(assets, name)] : []),
    ].find(existsSync);
    if (!from || name.split("/").includes(".."))
      throw Error("connect.pwa.manifest: file not found: " + src);
    emit(name, from);
  }
  const own = join(project, "manifest.webmanifest");
  if (existsSync(own))
    Object.assign(merged, JSON.parse(readFileSync(own, "utf8")));

  const links = favicons
    .map(
      ({ src, sizes, type }) =>
        `<link rel="icon" type="${type}"${sizes ? ` sizes="${sizes}"` : ""} href="${path}${escape(src)}"/>`,
    )
    .join("");
  if (!links) emit("icon.ico", join(assets, "icon.ico"));
  return {
    manifest: merged,
    copy: (out) => {
      for (const [name, from] of images) {
        mkdirSync(dirname(join(out, name)), { recursive: true });
        copyFileSync(from, join(out, name));
      }
    },
    page: (html) => {
      if (links)
        html = once(html, /<link rel="icon"[^>]*>/, links, "index.html");
      return once(html, "</head>", head.join("") + "</head>", "index.html");
    },
  };
}
