// Static icon names follow the app language set on <html> at startup.
const labels = {
  unpin: ['Unpin', '取消置顶'],
  prevPin: ['Previous pinned message', '上一条置顶消息'],
  nextPin: ['Next pinned message', '下一条置顶消息'],
  settings: ['Settings', '设置'],
  signup: ['Sign up', '注册'],
  newchat: ['Start a chat', '新建会话'],
  back: ['Back', '返回'],
  chatMenu: ['Conversation menu', '会话菜单'],
  messageMenu: ['Message menu', '消息菜单'],
  contactMenu: ['Contact menu', '联系人菜单'],
  close: ['Close', '关闭'],
  visibility: ['Show password', '显示密码'],
  clear: ['Clear search', '清空搜索'],
  remove: ['Remove', '移除'],
  clearAvatar: ['Remove avatar', '移除头像'],
  uploadAvatar: ['Upload avatar', '上传头像'],
  qr: ['QR code', '显示二维码'],
  share: ['Share', '分享'],
  copy: ['Copy', '复制'],
};

export function iconLabel(name) {
  return labels[name][document.documentElement.lang.startsWith('zh') ? 1 : 0];
}
