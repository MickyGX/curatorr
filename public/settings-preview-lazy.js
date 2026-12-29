// Start count estimates only when their controls are visible, never for hidden editors.
window.CuratorrSettingsPreview = {
  whenVisible(element, load) {
    if (!element) return;
    const observer = new IntersectionObserver(entries => {
      if (!entries.some(entry => entry.isIntersecting)) return;
      observer.disconnect();
      load();
    });
    observer.observe(element);
  },
};
