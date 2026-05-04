#!/usr/bin/env node
/**
 * Stan.ai Competitive Intelligence Dashboard Generator
 *
 * Reads data/stan-intel.json and template.html, injects STAN_DATA,
 * writes output/Stan_Intel_Dashboard.html.
 *
 * Usage:
 *   node stan-dashboard/generate-stan.js
 */

const fs = require('fs');
const path = require('path');

const ROOT = __dirname;
const DATA_PATH = path.join(ROOT, 'data', 'stan-intel.json');
const TEMPLATE_PATH = path.join(ROOT, 'template.html');
const OUTPUT_PATH = path.join(ROOT, 'output', 'Stan_Intel_Dashboard.html');

function main() {
  console.log('[generate-stan] Starting...');

  // 1. Read data JSON
  if (!fs.existsSync(DATA_PATH)) {
    console.error(`ERROR: ${DATA_PATH} not found. Run fetch-stan-data.py first.`);
    process.exit(1);
  }
  const data = JSON.parse(fs.readFileSync(DATA_PATH, 'utf8'));
  console.log(`  Generated at: ${data.generated_at}`);
  console.log(`  Total mentions: ${data.summary?.total_mentions || 0}`);
  console.log(`  Companies: ${(data.company_profiles || []).length}`);
  console.log(`  Calls: ${(data.all_calls || []).length}`);

  // 2. Read template HTML
  if (!fs.existsSync(TEMPLATE_PATH)) {
    console.error(`ERROR: ${TEMPLATE_PATH} not found.`);
    process.exit(1);
  }
  let html = fs.readFileSync(TEMPLATE_PATH, 'utf8');

  // 3. Inject data — replace the placeholder in template.html
  // Escape </script> to prevent XSS if any transcript string contains it
  const dataJson = JSON.stringify(data, null, 2).replace(/<\/script>/gi, '<\\/script>');
  html = html.replace(
    'const STAN_DATA = {};',
    `const STAN_DATA = ${dataJson};`
  );

  // 4. Write output
  const outputDir = path.dirname(OUTPUT_PATH);
  if (!fs.existsSync(outputDir)) {
    fs.mkdirSync(outputDir, { recursive: true });
  }
  fs.writeFileSync(OUTPUT_PATH, html, 'utf8');

  const sizeMb = (Buffer.byteLength(html) / (1024 * 1024)).toFixed(2);
  console.log(`  Output: ${OUTPUT_PATH} (${sizeMb} MB)`);
  console.log('  Done.');
}

main();
