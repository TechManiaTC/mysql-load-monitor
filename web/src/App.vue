<script setup>
import LoginView from "./views/LoginView.vue";
import OverviewView from "./views/OverviewView.vue";
import EventView from "./views/EventView.vue";
import ReplayView from "./views/ReplayView.vue";
import {
  replaceHistoryUrl,
  sanitizeNavigationUrl,
} from "./navigation";

const normalizedPath = window.location.pathname.replace(/\/+$/, "") || "/";
const isLoginPage = normalizedPath === "/login";

if (!isLoginPage) {
  const currentUrl = `${window.location.pathname}${window.location.search}`;
  const safeUrl = sanitizeNavigationUrl(currentUrl);
  if (safeUrl !== currentUrl) {
    try {
      replaceHistoryUrl(safeUrl);
    } catch {
      // Browser history may be unavailable in a restricted embedding.
    }
  }
}

function eventRouteFromPath(path) {
  const match = /^\/events\/([^/]+?)(\/replay)?$/.exec(path);
  if (!match) {
    return null;
  }
  try {
    return {
      id: decodeURIComponent(match[1]),
      replay: Boolean(match[2]),
    };
  } catch {
    return null;
  }
}

const eventRoute = eventRouteFromPath(normalizedPath);
</script>

<template>
  <LoginView v-if="isLoginPage" />
  <ReplayView
    v-else-if="eventRoute?.replay"
    :event-id="eventRoute.id"
  />
  <EventView
    v-else-if="eventRoute"
    :event-id="eventRoute.id"
  />
  <OverviewView v-else />
</template>
