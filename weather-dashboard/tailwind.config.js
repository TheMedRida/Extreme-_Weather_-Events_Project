/** @type {import('tailwindcss').Config} */
module.exports = {
    content: [
      "./src/**/*.{html,ts}",
    ],
    theme: {
      extend: {
        colors: {
          'risk-high': '#dc2626',
          'risk-moderate': '#f59e0b',
          'risk-normal': '#10b981',
        }
      },
    },
    plugins: [],
  }