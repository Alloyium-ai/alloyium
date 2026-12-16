import packageInfo from "../package.json";
import React, { useEffect, useState } from "react";
import { createRoot } from "react-dom/client";
import {
  ShieldCheck,
  LayoutDashboard,
  Layers,
  Inbox,
  Activity,
  History,
  LogOut,
  Menu,
  X,
  ArrowRight,
  LockKeyhole,
} from "lucide-react";
import { ApiError, Session, api, useCSRF } from "./api";
import { Loading, ErrorBox } from "./components";
import {
  Overview,
  Policies,
  PolicyDetail,
  Requests,
  Runs,
  RunDetail,
  AuditExplorer,
} from "./pages";
import "./style.css";
const nav = [
  { id: "overview", label: "Overview", icon: LayoutDashboard },
  { id: "policies", label: "Policies", icon: Layers },
  { id: "requests", label: "Requests", icon: Inbox },
  { id: "runs", label: "Runs", icon: Activity },
  { id: "audit", label: "Audit", icon: History },
];
function Login() {
  const code = new URLSearchParams(location.search).get("signin_error");
  return (
    <main className="login-page">
      <section className="login-story">
        <div className="brand">
          <ShieldCheck />
          <span>AgentGate</span>
        </div>
        <span className="pill">Policy control</span>
        <h1>
          Clear authority.
          <br />
          Traceable decisions.
        </h1>
        <p>
          Connect the policy a worker requests to the version a human approves
          and the evidence a run retains.
        </p>
        <div className="login-path">
          <span>Identity</span>
          <ArrowRight />
          <span>Authority</span>
          <ArrowRight />
          <span>Evidence</span>
        </div>
        <small>Private operator workspace</small>
      </section>
      <section className="login-panel">
        <LockKeyhole size={27} />
        <h2>Sign in to policy control</h2>
        <p>
          Your Authentik identity determines which records and decisions you can
          access.
        </p>
        {code && (
          <div className="error-box" role="alert">
            {code === "untrusted_groups"
              ? "Your Authentik groups do not grant access. Contact the application administrator."
              : "This sign-in did not complete. Start a new login."}
          </div>
        )}
        <a className="button" href="/auth/login">
          Continue with Authentik <ArrowRight size={17} />
        </a>
        <small>
          Secure browser sessions. Policy and run history stay with the control
          plane.
        </small>
      </section>
    </main>
  );
}
function App() {
  const [session, setSession] = useState<Session | null>();
  const [error, setError] = useState<unknown>();
  const [path, setPath] = useState(
    location.hash.startsWith("#/")
      ? location.hash.slice(2) || "overview"
      : "overview",
  );
  const [epoch, setEpoch] = useState(0);
  const [mobile, setMobile] = useState(false);
  const refresh = () => setEpoch((x) => x + 1);
  const navigate = (p: string) => {
    location.hash = "/" + p;
    setMobile(false);
  };
  useEffect(() => {
    api<Session>("session")
      .then((s) => {
        useCSRF(s.csrf_token);
        setSession(s);
      })
      .catch((e) => {
        if (e instanceof ApiError && e.status === 401) setSession(null);
        else setError(e);
      });
  }, []);
  useEffect(() => {
    const listener = () => {
      if (location.hash.startsWith("#/"))
        setPath(location.hash.slice(2) || "overview");
    };
    addEventListener("hashchange", listener);
    return () => removeEventListener("hashchange", listener);
  }, []);
  useEffect(() => {
    if (!session) return;
    const stream = new EventSource("/api/v1/events");
    let timer: ReturnType<typeof setTimeout>;
    stream.addEventListener("changed", () => {
      clearTimeout(timer);
      timer = setTimeout(refresh, 200);
    });
    stream.onerror = () => {
      api<Session>("session").catch((e) => {
        if (e.status === 401) {
          stream.close();
          setSession(null);
        }
      });
    };
    return () => {
      clearTimeout(timer);
      stream.close();
    };
  }, [session]);
  useEffect(() => {
    document.title = `${nav.find((x) => x.id === path.split("/")[0])?.label || "Policy control"} · AgentGate`;
  }, [path]);
  if (session === null) return <Login />;
  if (!session)
    return (
      <main className="boot">
        {error ? <ErrorBox error={error} /> : <Loading />}
      </main>
    );
  const actor = session.actor;
  const section = path.split("/")[0];
  let content: React.ReactNode;
  switch (section) {
    case "policies":
      content = path.includes("/") ? (
        <PolicyDetail
          id={path.split("/")[1]}
          actor={actor}
          epoch={epoch}
          navigate={navigate}
          refresh={refresh}
        />
      ) : (
        <Policies
          actor={actor}
          epoch={epoch}
          navigate={navigate}
          refresh={refresh}
        />
      );
      break;
    case "requests":
      content = <Requests actor={actor} epoch={epoch} refresh={refresh} />;
      break;
    case "runs":
      content = path.includes("/") ? (
        <RunDetail id={path.split("/")[1]} epoch={epoch} navigate={navigate} />
      ) : (
        <Runs epoch={epoch} navigate={navigate} />
      );
      break;
    case "audit":
      content = <AuditExplorer epoch={epoch} actor={actor} />;
      break;
    default:
      content = <Overview epoch={epoch} navigate={navigate} />;
  }
  return (
    <div className="app-shell">
      <a
        className="skip-link"
        href="#main-content"
        onClick={(event) => {
          event.preventDefault();
          document.getElementById("main-content")?.focus();
        }}
      >
        Skip to content
      </a>
      {mobile && (
        <button
          className="nav-overlay"
          aria-label="Close navigation"
          onClick={() => setMobile(false)}
        />
      )}
      <aside className={`sidebar ${mobile ? "open" : ""}`}>
        <a className="brand" href="#/overview">
          <ShieldCheck size={27} />
          <span>
            AgentGate<small>Policy control</small>
          </span>
        </a>
        <div className="workspace-tag">
          <span />
          Operator workspace
        </div>
        <nav aria-label="Main navigation">
          {nav.map(({ id, label, icon: Icon }) => (
            <a
              href={`#/${id}`}
              key={id}
              className={section === id ? "active" : ""}
              aria-current={section === id ? "page" : undefined}
              onClick={() => setMobile(false)}
            >
              <Icon size={19} />
              {label}
            </a>
          ))}
        </nav>
        <div className="sidebar-foot">
          <ShieldCheck size={20} />
          <div>
            <strong>Versioned by design</strong>
            <p>History follows every policy decision.</p>
          </div>
        </div>
      </aside>
      <div className="workspace">
        <header className="topbar">
          <div>
            <button
              className="mobile-menu icon-button"
              aria-label="Open navigation"
              onClick={() => setMobile(!mobile)}
            >
              {mobile ? <X /> : <Menu />}
            </button>
            {session.fixture_label && (
              <span className="badge pending">Synthetic acceptance</span>
            )}
            <span>
              Control plane <span className="breadcrumb">/</span>{" "}
              {nav.find((n) => n.id === section)?.label || "Overview"}
            </span>
          </div>
          <div className="account">
            <span className="avatar">
              {actor.subject.slice(0, 2).toUpperCase()}
            </span>
            <div>
              <strong>{actor.name || actor.subject}</strong>
              <small>{actor.roles.join(" · ")}</small>
            </div>
            <button
              className="icon-button"
              aria-label="Sign out"
              onClick={async () => {
                try {
                  await api("/auth/logout", "POST", {});
                  setSession(null);
                } catch (e) {
                  setError(e);
                }
              }}
            >
              <LogOut size={18} />
            </button>
          </div>
        </header>
        <main id="main-content" tabIndex={-1}>
          {Boolean(error) && <ErrorBox error={error} />} {content}
        </main>
        <footer className="workspace-footer">
          <span>Policy authority and execution evidence</span>
          <span>Private prototype · {packageInfo.version}</span>
        </footer>
      </div>
    </div>
  );
}
createRoot(document.getElementById("root")!).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
