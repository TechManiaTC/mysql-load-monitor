<script setup>
import { ref } from "vue";
import {
  CircleAlert,
  Database,
  Eye,
  EyeOff,
  LockKeyhole,
  LogIn,
  ShieldCheck,
  UserRound,
} from "@lucide/vue";
import { login } from "../api";
import {
  navigateToAppUrl,
  readReturnTo,
} from "../navigation";

const username = ref("");
const password = ref("");
const showPassword = ref(false);
const submitting = ref(false);
const errorMessage = ref("");
const returnTo = readReturnTo(window.location.search);

async function submit() {
  errorMessage.value = "";
  if (!username.value.trim() || !password.value) {
    errorMessage.value = "请输入用户名和密码";
    return;
  }
  submitting.value = true;
  try {
    await login({
      username: username.value,
      password: password.value,
    });
    navigateToAppUrl(returnTo, { replace: true });
  } catch (error) {
    password.value = "";
    errorMessage.value =
      error.status === 401
        ? "用户名或密码不正确"
        : "登录服务暂不可用，请稍后重试";
  } finally {
    submitting.value = false;
  }
}
</script>

<template>
  <main class="auth-page">
    <section class="auth-frame" aria-labelledby="login-title">
      <div class="auth-brand">
        <span class="brand-mark" aria-hidden="true">
          <Database :size="20" :stroke-width="2" />
        </span>
        <span class="brand-copy">
          <strong>MySQL 观测台</strong>
          <small>内部只读</small>
        </span>
      </div>

      <div class="auth-heading">
        <p class="section-label">
          <LockKeyhole :size="14" aria-hidden="true" />
          访问控制
        </p>
        <h1 id="login-title">内部人员登录</h1>
      </div>

      <form class="login-form" :aria-busy="submitting" @submit.prevent="submit">
        <label class="form-field">
          <span>用户名</span>
          <span class="field-control">
            <UserRound :size="17" aria-hidden="true" />
            <input
              v-model="username"
              name="username"
              type="text"
              autocomplete="username"
              autocapitalize="none"
              spellcheck="false"
              required
              :disabled="submitting"
            />
          </span>
        </label>

        <label class="form-field">
          <span>密码</span>
          <span class="field-control">
            <LockKeyhole :size="17" aria-hidden="true" />
            <input
              v-model="password"
              name="password"
              :type="showPassword ? 'text' : 'password'"
              autocomplete="current-password"
              required
              :disabled="submitting"
            />
            <button
              class="field-action"
              type="button"
              :aria-label="showPassword ? '隐藏密码' : '显示密码'"
              :title="showPassword ? '隐藏密码' : '显示密码'"
              @click="showPassword = !showPassword"
            >
              <EyeOff v-if="showPassword" :size="17" aria-hidden="true" />
              <Eye v-else :size="17" aria-hidden="true" />
            </button>
          </span>
        </label>

        <p v-if="errorMessage" class="form-error" role="alert">
          <CircleAlert :size="16" aria-hidden="true" />
          {{ errorMessage }}
        </p>

        <button class="primary-button" type="submit" :disabled="submitting">
          <LogIn :size="17" aria-hidden="true" />
          {{ submitting ? "正在登录" : "登录" }}
        </button>
      </form>

      <footer class="auth-boundary">
        <ShieldCheck :size="16" aria-hidden="true" />
        <span>仅限内部人员访问</span>
      </footer>
    </section>
  </main>
</template>
