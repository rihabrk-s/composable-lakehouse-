// Product pictures, drawn as SVG: a zellige pattern and a line icon.

const CATEGORY = {
  electronics: { label: "Électronique", color: "#1f5fbf" },
  home: { label: "Maison", color: "#c8791a" },
  fashion: { label: "Mode", color: "#b8432f" },
  books: { label: "Livres", color: "#7a4fa3" },
  sports: { label: "Sport", color: "#0f8a72" },
};

// French name and icon (64 × 64, stroked) of each kind of product.
const KIND = {
  Headphones: ["Casque audio", "M12 38v-6a20 20 0 0 1 40 0v6M12 36h6a3 3 0 0 1 3 3v10a3 3 0 0 1-3 3h-2a4 4 0 0 1-4-4zM52 36h-6a3 3 0 0 0-3 3v10a3 3 0 0 0 3 3h2a4 4 0 0 0 4-4z"],
  Keyboard: ["Clavier", "M8 20h48a3 3 0 0 1 3 3v20a3 3 0 0 1-3 3H8a3 3 0 0 1-3-3V23a3 3 0 0 1 3-3zM13 28h3M22 28h3M31 28h3M40 28h3M49 28h3M13 34h3M22 34h3M31 34h3M40 34h3M49 34h3M20 40h24"],
  Monitor: ["Écran", "M9 12h46a3 3 0 0 1 3 3v28a3 3 0 0 1-3 3H9a3 3 0 0 1-3-3V15a3 3 0 0 1 3-3zM32 46v8M22 54h20M14 37l10-10 7 6 9-11"],
  Webcam: ["Webcam", "M32 8a18 18 0 1 1 0 36 18 18 0 0 1 0-36zM32 18a8 8 0 1 1 0 16 8 8 0 0 1 0-16zM24 43l-5 12h26l-5-12"],
  Lamp: ["Lampe", "M22 10h20l8 22H14zM32 32v20M20 54h24M42 32v8"],
  Kettle: ["Bouilloire", "M20 20h20l6 32H14zM24 20a6 6 0 0 1 12 0M42 28h5a8 8 0 0 1 3 15M18 30l-9-5M30 11v3"],
  Blanket: ["Plaid", "M12 12h40v34H12zM12 22h40M12 36h40M24 12v34M40 12v34M16 46v7M24 46v7M32 46v7M40 46v7M48 46v7"],
  Chair: ["Chaise", "M20 8h24v22H20zM16 36h32M20 30v6M44 30v6M18 36l-2 20M46 36l2 20M20 46h24M28 8v22M36 8v22"],
  Jacket: ["Veste", "M24 10l8 6 8-6 12 8 4 30h-8l-2-16v22H18V32l-2 16H8l4-30zM32 16v38M24 38h4M36 38h4"],
  Sneakers: ["Baskets", "M6 42V24l8 2c4 3 8 3 11-2l19 12c8 1 14 4 14 10v4H6zM6 44h52M28 27l-4 5M34 31l-4 5M40 34l-4 5"],
  Scarf: ["Écharpe", "M14 14c11 7 25 7 36 0 1 9-6 16-18 16S13 23 14 14zM25 29l-9 25h11l7-24M36 30l5 24h11l-9-26M18 48h11M40 48h11"],
  Backpack: ["Sac à dos", "M18 24a14 14 0 0 1 28 0v30H18zM26 12V9a3 3 0 0 1 3-3h6a3 3 0 0 1 3 3v3M24 36h16v12H24zM24 41h16M18 32h-5v16h5M46 32h5v16h-5M28 24h8"],
  Novel: ["Roman", "M14 10h32a4 4 0 0 1 4 4v40H18a4 4 0 0 1-4-4zM14 50a4 4 0 0 1 4-4h32M24 20h16M24 27h10"],
  Atlas: ["Atlas", "M12 8h40v48H12zM32 18a13 13 0 1 1 0 26 13 13 0 0 1 0-26zM19 31h26M32 18c-7 8-7 18 0 26M32 18c7 8 7 18 0 26"],
  Cookbook: ["Livre de cuisine", "M12 8h40v48H12zM19 8v48M29 34h16v8H29zM29 34a5 5 0 0 1 1-10 7 7 0 0 1 14 0 5 5 0 0 1 1 10"],
  Biography: ["Biographie", "M12 8h40v48H12zM32 17a7 7 0 1 1 0 14 7 7 0 0 1 0-14zM20 46c1-8 6-11 12-11s11 3 12 11z"],
  "Yoga mat": ["Tapis de yoga", "M14 40a8 8 0 1 1 16 0 8 8 0 0 1-16 0zM19 40a3 3 0 1 1 6 0M22 48h32V20L30 34M22 32l24-14 8 2"],
  Football: ["Ballon", "M32 9a23 23 0 1 1 0 46 23 23 0 0 1 0-46zM32 22l9 7-3 11H26l-3-11zM32 22V10M41 29l12-4M38 40l7 10M26 40l-7 10M23 29l-12-4"],
  Dumbbells: ["Haltères", "M22 32h20M16 20h6v24h-6zM42 20h6v24h-6zM10 25h6v14h-6zM48 25h6v14h-6zM6 32h4M54 32h4"],
  Racket: ["Raquette", "M38 8c10 0 16 7 16 15s-8 17-17 17-14-6-14-14S29 8 38 8zM27 36L11 54M31 12v26M39 8v32M47 11v26M24 20h29M23 29h29"],
};

const STAR = "M100 50L85.4 64.6V85.4H64.6L50 100 35.4 85.4H14.6V64.6L0 50 14.6 35.4V14.6H35.4L50 0 64.6 14.6H85.4V35.4Z";

export const categories = CATEGORY;

export function describe(product) {
  const kind = Object.keys(KIND).find((name) => product.name.endsWith(name));
  const [label, icon] = KIND[kind] ?? [product.name, ""];
  return { label, icon, category: CATEGORY[product.category] };
}

// The product number varies the size and the colours of the pattern, so that two
// products of the same kind do not look the same.
export function picture(product) {
  const { icon, category } = describe(product);
  const number = Number(product.product_id.slice(5));
  const size = [44, 56, 68][number % 3];
  const turn = number % 2 ? 0 : 45;
  const id = `z${number}`;
  return `<svg viewBox="0 0 220 160" preserveAspectRatio="xMidYMid slice" aria-hidden="true">
    <defs><pattern id="${id}" width="${size}" height="${size}" patternUnits="userSpaceOnUse" patternTransform="rotate(${turn} 110 80)">
      <g transform="scale(${size / 100})">
        <path d="STAR_PATH" fill="#fff" fill-opacity=".17"/>
        <path d="STAR_PATH" fill="${category.color}" transform="translate(27 27) scale(.46)"/>
        <path d="M0 0L14 0 0 14ZM100 0L86 0 100 14ZM0 100L14 100 0 86ZM100 100L86 100 100 86Z" fill="#fff" fill-opacity=".34"/>
      </g></pattern></defs>
    <rect width="220" height="160" fill="${category.color}"/>
    <rect width="220" height="160" fill="url(#${id})"/>
    <circle cx="110" cy="80" r="47" fill="#fff"/>
    <g transform="translate(78 48)" fill="none" stroke="${category.color}" stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round"><path d="${icon}"/></g>
  </svg>`.replaceAll("STAR_PATH", STAR);
}
