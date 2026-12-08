const themeButton = document.getElementById('theme');
function setTheme(theme) {
 document.documentElement.dataset.theme = theme;
 themeButton.textContent = theme === 'dark' ? 'Light mode' : 'Dark mode';
 localStorage.setItem('delivery-theme', theme);
}
setTheme(localStorage.getItem('delivery-theme') || 'dark');
themeButton.onclick = () => setTheme(document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark');
