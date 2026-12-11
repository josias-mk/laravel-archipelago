import { defineConfig } from 'vitepress'

export default defineConfig({
  title: 'Laravel Archipelago',
  // GitHub Pages serves the site under the repository's name
  base: '/laravel-archipelago/',
  description: 'Des applications Laravel Rust en microservices : appels signés, événements fiables, copies en lecture seule.',
  lang: 'fr-FR',
  cleanUrls: true,
  themeConfig: {
    search: { provider: 'local' },
  },
  // fr and en are peers, with no root locale: the language switch maps /fr/x to /en/x
  locales: {
    fr: {
      label: 'Français',
      lang: 'fr-FR',
      link: '/fr/',
      description: 'Des applications Laravel Rust en microservices : appels signés, événements fiables, copies en lecture seule.',
      themeConfig: {
        outline: { level: [2, 3], label: 'Sur cette page' },
        docFooter: { prev: 'Page précédente', next: 'Page suivante' },
        sidebarMenuLabel: 'Menu',
        returnToTopLabel: 'Retour en haut',
        darkModeSwitchLabel: 'Thème',
        langMenuLabel: 'Changer de langue',
        nav: [
          { text: 'Comprendre', link: '/fr/understand/example' },
          { text: 'Dialoguer', link: '/fr/talk/choosing' },
          { text: 'Étendre', link: '/fr/extend/driver' },
          { text: 'Exploiter', link: '/fr/run/testing' },
          { text: 'Référence', link: '/fr/reference/configuration' },
        ],
        sidebar: [
          {
            text: '1. Comprendre',
            items: [
              { text: 'Laravel Archipelago', link: '/fr/' },
              { text: 'Le projet d’exemple', link: '/fr/understand/example' },
              { text: 'Brancher un service', link: '/fr/understand/service' },
              { text: 'Les mots employés', link: '/fr/understand/words' },
            ],
          },
          {
            text: '2. Faire parler les services',
            items: [
              { text: 'Appel, événement ou copie ?', link: '/fr/talk/choosing' },
              { text: 'Ce que les services partagent', link: '/fr/talk/common' },
              { text: 'Appeler un autre service', link: '/fr/talk/calls' },
              { text: 'Publier et traiter des événements', link: '/fr/talk/events' },
              { text: 'Garder une copie des données d’un autre service', link: '/fr/talk/copies' },
              { text: 'Programmes dans d’autres langages', link: '/fr/talk/other-languages' },
            ],
          },
          {
            text: '3. Étendre',
            items: [{ text: 'Écrire un pilote', link: '/fr/extend/driver' }],
          },
          {
            text: '4. Exploiter',
            items: [
              { text: 'Tester un service', link: '/fr/run/testing' },
              { text: 'Déployer un service', link: '/fr/run/deploying' },
              { text: 'Exploiter le flux d’événements', link: '/fr/run/streams' },
            ],
          },
          {
            text: '5. Référence',
            items: [
              { text: 'Configuration', link: '/fr/reference/configuration' },
              { text: 'Appels en HTTP', link: '/fr/reference/rpc-http' },
              { text: 'Flux d’événements Redis', link: '/fr/reference/stream-redis' },
              { text: 'Commandes', link: '/fr/reference/commands' },
            ],
          },
        ],
      },
    },
    en: {
      label: 'English',
      lang: 'en-US',
      link: '/en/',
      description: 'Laravel Rust applications as microservices: signed calls, reliable events, read-only copies.',
      themeConfig: {
        outline: { level: [2, 3], label: 'On this page' },
        nav: [
          { text: 'Understand', link: '/en/understand/example' },
          { text: 'Talk', link: '/en/talk/choosing' },
          { text: 'Extend', link: '/en/extend/driver' },
          { text: 'Run', link: '/en/run/testing' },
          { text: 'Reference', link: '/en/reference/configuration' },
        ],
        sidebar: [
          {
            text: '1. Understand',
            items: [
              { text: 'Laravel Archipelago', link: '/en/' },
              { text: 'The example project', link: '/en/understand/example' },
              { text: 'Connecting a service', link: '/en/understand/service' },
              { text: 'The words used', link: '/en/understand/words' },
            ],
          },
          {
            text: '2. Making the services talk',
            items: [
              { text: 'Call, event or copy?', link: '/en/talk/choosing' },
              { text: 'What the services share', link: '/en/talk/common' },
              { text: 'Calling another service', link: '/en/talk/calls' },
              { text: 'Publishing and handling events', link: '/en/talk/events' },
              { text: 'Keeping a copy of another service’s data', link: '/en/talk/copies' },
              { text: 'Programs in other languages', link: '/en/talk/other-languages' },
            ],
          },
          {
            text: '3. Extend',
            items: [{ text: 'Writing a driver', link: '/en/extend/driver' }],
          },
          {
            text: '4. Run',
            items: [
              { text: 'Testing a service', link: '/en/run/testing' },
              { text: 'Deploying a service', link: '/en/run/deploying' },
              { text: 'Running the event stream', link: '/en/run/streams' },
            ],
          },
          {
            text: '5. Reference',
            items: [
              { text: 'Configuration', link: '/en/reference/configuration' },
              { text: 'Calls over HTTP', link: '/en/reference/rpc-http' },
              { text: 'Redis event streams', link: '/en/reference/stream-redis' },
              { text: 'Commands', link: '/en/reference/commands' },
            ],
          },
        ],
      },
    },
  },
})
