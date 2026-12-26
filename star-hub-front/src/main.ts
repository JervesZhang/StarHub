import { createApp } from 'vue'
import { createPinia } from 'pinia'
import dayjs from 'dayjs'
import 'dayjs/locale/zh-cn'
import 'ant-design-vue/dist/reset.css'

dayjs.locale('zh-cn')

import App from './App.vue'
import router from './router'
import { resourceDirective } from './directives/resource'
import { useAppStore } from './stores/app'
import './styles/global.css'

const app = createApp(App)

app.use(createPinia())
useAppStore().initRegion()
app.use(router)
app.directive('resource', resourceDirective)

app.mount('#app')
