<script setup lang="ts">
import { computed } from "vue";
import { useRoute } from "vue-router";
import { ConfigProvider, theme } from "ant-design-vue";
import zhCN from "ant-design-vue/es/locale/zh_CN";
import DefaultLayout from "./layouts/DefaultLayout.vue";
import BlankLayout from "./layouts/BlankLayout.vue";

const route = useRoute();
const isBlank = computed(() => route.meta.layout === "blank");

const antdTheme = {
  algorithm: theme.defaultAlgorithm,
  token: {
    colorPrimary: "#1f7a4d",
    colorSuccess: "#1f7a4d",
    colorLink: "#1f7a4d",
    colorPrimaryBg: "#e7f4ec", // --brand-soft: 高亮背景浅绿
    colorPrimaryBgHover: "#e7f4ec",
    borderRadius: 4,
    fontFamily: "'Segoe UI', 'PingFang SC', 'Microsoft YaHei', sans-serif",
    fontSize: 13,
  },
  components: {
    Tag: {
      colorSuccessBg: "transparent",
      colorSuccessBorder: "#1f7a4d",
    },
  },
};
</script>

<template>
  <ConfigProvider :theme="antdTheme" :locale="zhCN">
    <BlankLayout v-if="isBlank" />
    <DefaultLayout v-else />
  </ConfigProvider>
</template>
