import { FormEvent, useState } from "react";
import { useMutation } from "@tanstack/react-query";
import { login } from "../api/client";
import type { AuthSession } from "../api/types";

interface LoginPageProps {
  onAuthenticated: (session: AuthSession) => void;
}

export function LoginPage({ onAuthenticated }: LoginPageProps) {
  const [username, setUsername] = useState("");
  const [password, setPassword] = useState("");
  const loginMutation = useMutation({
    mutationFn: () => login(username.trim(), password),
    onSuccess: onAuthenticated
  });

  const submit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (!username.trim() || !password || loginMutation.isPending) {
      return;
    }
    loginMutation.mutate();
  };

  return (
    <main className="login-page">
      <section className="login-card">
        <div className="login-brand">
          <div className="brand__mark">W</div>
          <div>
            <strong>WebOne</strong>
            <span>Observability Control Plane</span>
          </div>
        </div>
        <div className="login-heading">
          <span className="eyebrow">Protected Dashboard</span>
          <h1>登录观测控制台</h1>
          <p>请输入管理员账号，查看任务事件、服务状态和跨节点日志。</p>
        </div>
        <form className="login-form" onSubmit={submit}>
          <label>
            <span>用户名</span>
            <input
              autoComplete="username"
              autoFocus
              name="username"
              type="text"
              value={username}
              onChange={(event) => setUsername(event.target.value)}
            />
          </label>
          <label>
            <span>密码</span>
            <input
              autoComplete="current-password"
              name="password"
              type="password"
              value={password}
              onChange={(event) => setPassword(event.target.value)}
            />
          </label>
          {loginMutation.isError ? (
            <p className="login-error">账号或密码错误，请重新输入。</p>
          ) : null}
          <button disabled={!username.trim() || !password || loginMutation.isPending} type="submit">
            {loginMutation.isPending ? "登录中..." : "登录"}
          </button>
        </form>
      </section>
    </main>
  );
}
