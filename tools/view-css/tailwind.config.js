// The Wippy proxy configures the Tailwind CDN build of the page with these colours (backed by the
// PrimeVue theme variables the proxy injects); the stylesheet is generated with the same palette.
const steps = [50, 100, 200, 300, 400, 500, 600, 700, 800, 900, 950];
const themeColor = (variable) => `color-mix(in srgb, var(${variable}) calc(100% * <alpha-value>), transparent)`;
const scale = (name, withZero) => Object.fromEntries(
  (withZero ? [0, ...steps] : steps).map((step) => [step, themeColor(`--p-${name}-${step}`)]),
);

module.exports = {
  content: ['../../src/session/views/*.jet', '../../src/session/views/*.lua'],
  theme: {
    extend: {
      colors: {
        primary: {
          DEFAULT: themeColor('--p-primary-color'),
          emphasis: themeColor('--p-primary-hover-color'),
          'emphasis-alt': themeColor('--p-primary-active-color'),
          contrast: themeColor('--p-primary-contrast-color'),
          ...scale('primary'),
        },
        surface: scale('surface', true),
        secondary: Object.fromEntries(steps.map((step) => [step, `var(--p-secondary-${step})`])),
      },
    },
  },
  plugins: [],
};
