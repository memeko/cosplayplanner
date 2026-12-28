document.querySelectorAll('[data-confirm]').forEach(button => {
  button.onclick = () => window.confirm(button.dataset.confirm)
})
document.querySelectorAll('.copy').forEach(button => {
  button.onclick = async () => {
    const url = button.previousElementSibling.href
    try {
      await navigator.clipboard.writeText(url)
      button.textContent = 'Скопировано'
    } catch {
      window.prompt('Скопируйте ссылку', url)
    }
  }
})

const filters = document.querySelector('#filters')
if (filters) {
  const grid = document.querySelector('#tiles')
  const tiles = Array.from(grid.children)
  function refresh() {
    const category = filters.querySelector('#category').value
    const low = filters.querySelector('#low').value
    const high = filters.querySelector('#high').value
    const order = filters.querySelector('#order').value
    const sorted = tiles.slice()
    if (order !== 'category') {
      sorted.sort((a, b) => {
        const x = a.dataset.price, y = b.dataset.price
        if (!x || !y) return Number(!x) - Number(!y)
        return order === 'asc' ? x - y : y - x
      })
    }
    for (const tile of sorted) {
      const {price, category: group} = tile.dataset
      tile.hidden = Boolean((category && group !== category) ||
        (low && (!price || +price < +low)) || (high && (!price || +price > +high)))
      grid.append(tile)
    }
    document.querySelector('#empty').hidden = tiles.some(tile => !tile.hidden)
  }
  filters.addEventListener('input', refresh)
  refresh()
}

const address = document.querySelector('input[name="slug"][data-suggest]')
if (address) {
  const nick = address.form.elements.nick
  const suggest = () => {
    address.value = nick.value.toLowerCase().trim().replace(/[^\p{L}\p{N}_.-]+/gu, '-')
      .replace(/^-+|-+$/g, '').slice(0, 50)
  }
  if (!address.value) suggest()
  nick.addEventListener('input', suggest)
  address.addEventListener('input', () => nick.removeEventListener('input', suggest), {once: true})
}
