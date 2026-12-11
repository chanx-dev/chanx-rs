import { defineConfig } from 'vitepress';
import type MarkdownIt from 'markdown-it';

const repo = 'https://github.com/chanx-dev/chanx-rs';
const api = 'https://docs.rs/chanx';

// The pages are also rustdoc input (crates/chanx-docs-check compiles every snippet), so
// their fences carry rustdoc attributes (```rust,no_run) and hidden lines ("# use ...").
// Show them as rustdoc does: plain Rust, without the hidden lines.
function rustdocFences(md: MarkdownIt) {
  md.core.ruler.after('block', 'rustdoc-fences', (state) => {
    for (const token of state.tokens) {
      if (token.type !== 'fence') continue;
      const [lang, ...attrs] = token.info.trim().split(/[\s,]+/);
      if (lang !== 'rust') continue;
      // Keep VitePress's own attributes, such as {1,3} line highlights.
      token.info = ['rust', ...attrs.filter((attr) => attr.startsWith('{'))].join(' ');
      token.content = token.content
        .split('\n')
        .filter((line) => {
          const code = line.trimStart();
          return code !== '#' && !code.startsWith('# ');
        })
        // rustdoc's escape: "##" at the start of a line is a literal "#".
        .map((line) => line.replace(/^(\s*)##/, '$1#'))
        .join('\n');
    }
  });
}

const sidebar = [
  {
    text: 'Introduction',
    items: [
      { text: 'Why chanx-rs', link: '/introduction/why' },
      { text: 'Quick start', link: '/introduction/quick-start' },
      { text: 'Tutorial: a chat server', link: '/tutorial/chat-server' },
    ],
  },
  {
    text: 'Guide',
    items: [
      { text: 'Messages', link: '/guide/messages' },
      { text: 'Consumers', link: '/guide/consumers' },
      { text: 'Topics', link: '/guide/topics' },
      { text: 'Groups and events', link: '/guide/groups-and-events' },
      { text: 'Authentication', link: '/guide/authentication' },
      { text: 'Errors', link: '/guide/errors' },
      { text: 'Testing', link: '/guide/testing' },
      { text: 'AsyncAPI', link: '/guide/asyncapi' },
      { text: 'Configuration', link: '/guide/configuration' },
      { text: 'Concurrency', link: '/guide/concurrency' },
      { text: 'Streaming', link: '/guide/streaming' },
      { text: 'Logging', link: '/guide/logging' },
    ],
  },
  {
    text: 'Frameworks',
    items: [
      { text: 'axum', link: '/frameworks/axum' },
      { text: 'actix-web', link: '/frameworks/actix-web' },
      { text: 'warp', link: '/frameworks/warp' },
      { text: 'poem', link: '/frameworks/poem' },
      { text: 'salvo', link: '/frameworks/salvo' },
      { text: 'Rocket', link: '/frameworks/rocket' },
      { text: 'hyper', link: '/frameworks/hyper' },
    ],
  },
  {
    text: 'Layers',
    items: [
      { text: 'Channel layers', link: '/layers/' },
      { text: 'In-memory layer', link: '/layers/in-memory' },
      { text: 'Redis layer', link: '/layers/redis' },
    ],
  },
  {
    text: 'Reference',
    items: [
      { text: 'API (docs.rs)', link: api },
      { text: 'Protocol', link: '/reference/protocol' },
      { text: 'Clients', link: '/reference/clients' },
      { text: 'Differences from Python and Go', link: '/reference/differences' },
      { text: 'Changelog', link: `${repo}/blob/main/CHANGELOG.md` },
    ],
  },
];

export default defineConfig({
  title: 'chanx-rs',
  description:
    'Structured WebSockets for Rust: typed handlers, validation, groups and topics across processes, and AsyncAPI, on the chanx protocol.',
  cleanUrls: true,
  // Pages link to the server the reader runs, at localhost.
  ignoreDeadLinks: 'localhostLinks',
  head: [
    ['meta', { name: 'theme-color', content: '#1e3a8a' }],
    [
      'meta',
      {
        property: 'og:image',
        content: 'https://rs.chanx.dev/brand/social-card.png',
      },
    ],
    ['meta', { property: 'og:image:alt', content: 'chanx-rs: structured WebSockets for Rust' }],
    ['meta', { name: 'twitter:card', content: 'summary_large_image' }],
    ['link', { rel: 'icon', type: 'image/svg+xml', href: '/logo.svg' }],
    ['link', { rel: 'icon', type: 'image/png', sizes: '32x32', href: '/favicon-32.png' }],
    ['link', { rel: 'apple-touch-icon', href: '/apple-touch-icon.png' }],
  ],
  markdown: {
    config: (md) => {
      md.use(rustdocFences);
    },
  },
  themeConfig: {
    // The wordmark already spells the name, so the text title is hidden.
    logo: {
      light: '/brand/chanx-rs-wordmark.svg',
      dark: '/brand/chanx-rs-wordmark-dark.svg',
      alt: 'chanx-rs',
    },
    siteTitle: false,
    nav: [
      {
        text: 'Guide',
        link: '/introduction/quick-start',
        activeMatch: '^/(introduction|tutorial|guide)/',
      },
      { text: 'Frameworks', link: '/frameworks/axum', activeMatch: '^/frameworks/' },
      { text: 'Layers', link: '/layers/', activeMatch: '^/layers/' },
      {
        text: 'Reference',
        activeMatch: '^/reference/',
        items: [
          { text: 'API (docs.rs)', link: api },
          { text: 'Protocol', link: '/reference/protocol' },
          { text: 'Clients', link: '/reference/clients' },
          { text: 'Differences from Python and Go', link: '/reference/differences' },
          { text: 'Changelog', link: `${repo}/blob/main/CHANGELOG.md` },
        ],
      },
      {
        text: 'Ecosystem',
        items: [
          { text: 'chanx (Python)', link: 'https://python.chanx.dev' },
          { text: 'chanx-js (TypeScript)', link: 'https://js.chanx.dev/' },
          { text: 'chanx-go', link: 'https://go.chanx.dev/' },
          { text: 'chanx-kit', link: 'https://kit.chanx.dev/' },
        ],
      },
    ],
    sidebar,
    search: { provider: 'local' },
    editLink: { pattern: `${repo}/edit/main/docs/:path`, text: 'Edit this page' },
    socialLinks: [{ icon: 'github', link: repo }],
    footer: { message: 'MIT licensed' },
    outline: [2, 3],
  },
});
