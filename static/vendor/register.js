(function() {
    var EpIconPlugin = {
        install: function(app) {
            if (typeof ElementPlusIconsVue === 'undefined') {
                console.error('ElementPlusIconsVue not loaded');
                return;
            }
            for (var key in ElementPlusIconsVue) {
                if (ElementPlusIconsVue.hasOwnProperty(key)) {
                    // 注册驼峰格式：HomeFilled
                    app.component(key, ElementPlusIconsVue[key]);
                    // 注册小写连字符格式：home-filled
                    var kebabKey = key.replace(/([A-Z])/g, '-$1').toLowerCase().replace(/^-/, '');
                    app.component(kebabKey, ElementPlusIconsVue[key]);
                }
            }
        }
    };
    window.EpIconPlugin = EpIconPlugin;
})();