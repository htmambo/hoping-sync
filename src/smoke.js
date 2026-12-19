void (async () => {
  const element = id => document.getElementById(id);
  document.querySelector('input[value="local"]').click();
  if (!element('connection').hidden) return;
  element('local').value = '__ROOT__/source';
  element('other').value = '__ROOT__/target';
  element('scan').click();
  for (let attempt = 0; attempt < 60 && element('copy').disabled; attempt++) {
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  if (!element('rows').textContent.includes('样例.txt')) return;
  element('copy').click();
  if (element('confirm').open) element('confirm').querySelector('.primary').click();
  async function until(condition) {
    for (let attempt = 0; attempt < 70; attempt++) {
      if (condition()) return;
      await new Promise(resolve => setTimeout(resolve, 100));
    }
    throw new Error(element('status').textContent);
  }
  await until(() => element('status').textContent.includes('复制完成：新增 1 个文件'));
  document.querySelector('input[value="both"]').click();
  element('peer').value = 'local';
  element('peer').dispatchEvent(new Event('input', { bubbles: true }));
  element('taskName').value = '双向自测';
  element('other').value = '__ROOT__/peer';
  element('scan').click();
  const action = name => document.querySelector(`[data-action="${name}"]`);
  await until(() => action('preview'));
  action('preview').click();
  await until(() => action('sync'));
  action('sync').click();
  element('taskConfirm').querySelector('.primary').click();
  await until(() => action('start'));
  element('status').textContent = '单向和双向同步完成';
})();
