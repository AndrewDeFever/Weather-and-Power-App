'use strict';
(function () {
  if (location.hostname !== 'wnp.subrealstudios.com' || navigator.globalPrivacyControl === true) return;
  const id = 'G-8W8GCFLMLM';
  const page = location.pathname === '/about.html' ? 'about' : location.pathname === '/privacy.html' ? 'privacy' : 'dashboard';
  const canonical = 'https://wnp.subrealstudios.com/' + (page === 'dashboard' ? '' : page + '.html');
  window.dataLayer = window.dataLayer || [];
  function gtag(){ window.dataLayer.push(arguments); }
  window.gtag = gtag;
  gtag('js', new Date());
  gtag('config', id, {send_page_view:false, allow_google_signals:false, allow_ad_personalization_signals:false, page_location:canonical, page_referrer:document.referrer ? new URL(document.referrer).origin : ''});
  gtag('event','page_view',{page_location:canonical,page_title:document.title});
  const script = document.createElement('script');
  script.async = true;
  script.src = 'https://www.googletagmanager.com/gtag/js?id=' + id;
  document.head.appendChild(script);
  function event(name, params){ gtag('event',name,Object.assign({page_location:canonical},params)); }
  const layers = ['weather','temperature','pop12','wind','hazards'];
  document.addEventListener('click',function(e){
    const el = e.target.closest && e.target.closest('button,a,.leaflet-marker-icon');
    if (!el) return;
    if (layers.includes(el.dataset.forecastLayer)) event('forecast_layer_select',{layer:el.dataset.forecastLayer});
    else if (el.id === 'btn') event('location_search',{method:'button'});
    else if (el.classList.contains('leaflet-marker-icon')) event('map_location_select',{method:'marker'});
    else if (['forecastCurrentTime','forecastPrevTime','forecastNextTime'].includes(el.id)) event('forecast_time_change',{method:el.id});
    else if (['opsOpenGoogleMaps','opsOpenOutageMap'].includes(el.id)) event('source_open',{source:el.id==='opsOpenGoogleMaps'?'map':'utility'});
  },true);
  document.addEventListener('keydown',function(e){if(e.target.id==='q' && e.key==='Enter') event('location_search',{method:'keyboard'});},true);
  document.addEventListener('change',function(e){if(e.target.id==='forecastTimeSlider') event('forecast_time_change',{method:'slider'});},true);
})();
