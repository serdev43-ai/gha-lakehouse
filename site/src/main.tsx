import { type JSX, StrictMode, useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import { About, REPO } from "./pages/About";
import { BusFactor } from "./pages/BusFactor";
import { Languages } from "./pages/Languages";
import { MergeTime } from "./pages/MergeTime";
import { Trending } from "./pages/Trending";
import "./styles.css";

// Hash routes: GitHub Pages has no server-side fallback for deep links.
const PAGES: Record<string, { label: string; Page: () => JSX.Element }> = {
  trending: { label: "Trending", Page: Trending },
  languages: { label: "Languages", Page: Languages },
  "merge-time": { label: "Time to merge", Page: MergeTime },
  "bus-factor": { label: "Bus factor", Page: BusFactor },
  about: { label: "About", Page: About },
};
const route = () => {
  const key = location.hash.replace(/^#\/?/, "");
  return key in PAGES ? key : "trending";
};

function App() {
  const [key, setKey] = useState(route);
  const main = useRef<HTMLElement>(null);
  const first = useRef(true);
  useEffect(() => {
    const on = () => setKey(route());
    addEventListener("hashchange", on);
    return () => removeEventListener("hashchange", on);
  }, []);
  const page = PAGES[key] as (typeof PAGES)[string];
  useEffect(() => {
    document.title = `${page.label} – OSS Ecosystem Pulse`;
    if (first.current) {
      first.current = false;
      return;
    }
    scrollTo(0, 0);
    main.current?.querySelector("h1")?.focus({ preventScroll: true });
  }, [page]);
  return (
    <>
      <a
        className="skip"
        href="#main"
        onClick={(e) => {
          e.preventDefault(); // the hash belongs to the router
          main.current?.querySelector("h1")?.focus();
        }}
      >
        Skip to content
      </a>
      <header>
        <a className="brand" href="#/trending">
          OSS Ecosystem Pulse
        </a>
        <nav aria-label="Pages">
          {Object.entries(PAGES).map(([k, p]) => (
            <a key={k} href={`#/${k}`} aria-current={k === key ? "page" : undefined}>
              {p.label}
            </a>
          ))}
        </nav>
      </header>
      <main id="main" ref={main} key={key}>
        <page.Page />
      </main>
      <footer>
        Data: <a href="https://www.gharchive.org/">GH Archive</a>. Code and method:{" "}
        <a href={REPO}>GitHub</a>.
      </footer>
    </>
  );
}

createRoot(document.getElementById("root") as HTMLElement).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
