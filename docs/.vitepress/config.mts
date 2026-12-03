import { defineConfig } from 'vitepress'

export default defineConfig({
  title: 'Laravel Microservice · proposition',
  description: 'Des applications Laravel Rust en microservices : appels signés, événements fiables, copies en lecture seule.',
  lang: 'fr-FR',
  cleanUrls: true,
  themeConfig: {
    search: { provider: 'local' },
    outline: { level: [2, 3], label: 'Sur cette page' },
    docFooter: { prev: 'Page précédente', next: 'Page suivante' },
    sidebarMenuLabel: 'Menu',
    returnToTopLabel: 'Retour en haut',
    darkModeSwitchLabel: 'Thème',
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
          { text: 'Laravel Microservice', link: '/fr/' },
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
})
