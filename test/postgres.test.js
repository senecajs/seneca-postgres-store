const Assert = require('node:assert/strict')
const NodeTest = require('node:test')
const Seneca = require('seneca')
const { before, beforeEach, afterEach, describe, it } = NodeTest

const PgStore = require('..')
const DbConfig = require('./support/db/config')
const Shared = require('@seneca/store-test')

const Async = require('async')
const Uuid = require('crypto').randomUUID
const Util = require('util')

const POSTGRES_STORE_NAME = 'postgresql-store'


describe('seneca postgres plugin', () => {
  describe('shared tests', () => {
    const si = makeSenecaForTest()

    before(() => {
      return new Promise(done => {
        si.ready(done)
      })
    })

    describe('basic tests', () => {
      Shared.basictest({
        seneca: si,
        senecaMerge: makeSenecaForTest({ postgres_opts: { merge: false } }),
        script: NodeTest
      })
    })

    describe('sort tests', () => {
      Shared.sorttest({
        seneca: si,
        script: NodeTest
      })
    })

    describe('limit tests', () => {
      Shared.limitstest({
        seneca: si,
        script: NodeTest
      })
    })

    describe('sql tests', () => {
      Shared.sqltest({
        seneca: si,
        script: NodeTest
      })
    })

    describe('upsert tests', () => {
      Shared.upserttest({
        seneca: si,
        script: NodeTest
      })
    })
  })

  describe('postgres', function () {
    const si = makeSenecaForTest()

    before(() => {
      return new Promise(done => {
        si.ready(done)
      })
    })

    beforeEach(clearDb(si))

    beforeEach(createEntities(si, 'foo', [{
      id$: 'foo1',
      p1: 'v1'
    }, {
      id$: 'foo2',
      p1: 'v2',
      p2: 'z2'
    }]))

    it('save with passing an external id', () => new Promise((resolve, reject) => {
      const idPrefix = 'test_' + Uuid()

      si.add({role: 'sql', hook: 'generate_id', target: POSTGRES_STORE_NAME}, function (args, done) {
        return done(null, {id: idPrefix + Uuid()})
      })

      const foo = si.make('foo')
      foo.p1 = 'v1'
      foo.p2 = 'v2'

      return foo.save$(function (err, foo1) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.ok(foo1.id != null)
          Assert.ok(foo1.id.startsWith(idPrefix))
        } catch (err) {
          return reject(err)
        }

        return foo1.load$(foo1.id, function (err, foo2) {
          if (err) {
            return reject(err)
          }

          try {
            Assert.ok(foo2 != null)
            Assert.equal(foo2.id, foo1.id)
            Assert.equal(foo2.p1, 'v1')
            Assert.equal(foo2.p2, 'v2')
          } catch (err) {
            return reject(err)
          }

          return resolve()
        })
      })
    }))

    it('should support opaque ids (array) and fields$', () => new Promise((resolve, reject) => {
      const foo = si.make('foo')

      return foo.list$({id: ['foo1', 'foo2'], fields$: ['p1']}, function (err, out) {
        if (err) {
          return reject(err)
        }

        const res = sortBy(out, x => x.p1)

        try {
          Assert.equal(res.length, 2)
          Assert.equal(res[0].p1, 'v1')
          Assert.ok(res[0].p2 == null)
          Assert.ok(res[0].p3 == null)
          Assert.equal(res[1].p1, 'v2')
          Assert.ok(res[1].p2 == null)
          Assert.ok(res[1].p3 == null)
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))
  })

  // Transactions need entity.begin/end/rollback/state with the
  // transaction details in msg.details(), which only seneca-entity
  // 21.0.x provides. @seneca/entity has no transaction API, so these
  // tests run only after `npm install --no-save seneca-entity@21.0.2`.
  const entityHasTransactions = (() => {
    try {
      return /^21\.0\./.test(require('seneca-entity/package.json').version)
    } catch (_err) {
      return false
    }
  })()

  // node:test does not run the body of a skipped suite, so only the test
  // is skipped, which keeps it in the report as lab did.
  describe('transaction', function () {
    if (!entityHasTransactions) {
      return it('requires seneca-entity 21.0.x', { skip: true }, () => {})
    }
    // Pass the module itself, so that the plugin is the version checked
    // above, whatever Seneca's own name lookup would find.
    const si = makeSenecaForTest({
      entity: require('seneca-entity'),
      entity_opts: { transaction: {active:true} }
    })

    before(() => {
      return new Promise(done => {
        si.ready(done)
      })
    })

    beforeEach(clearDb(si))

    afterEach(clearDb(si))

    it('happy', async () => {
      let s0 = await si.entity.begin()
      await s0.entity('foo').data$({p1:'t1'}).save$()
      let tx0 = await s0.entity.end()

      // The handle also has an id, and a rollback result also has
      // rollback: true, so compare the nested objects partially.
      Assert.partialDeepStrictEqual(tx0.handle, { name: 'postgres' })
      Assert.partialDeepStrictEqual(tx0.result, { done: true })
      // console.log(tx0)
      // console.dir(tx0.trace)

      let foos = await si.entity('foo').list$()
      Assert.equal(foos.length, 1)
      Assert.equal(foos[0].p1, 't1')
    })

    
    it('rollback', async () => {
      let s0 = await si.entity.begin()

      await s0.entity('foo').data$({p1:'t1'}).save$()

      let tx0 = await s0.entity.rollback()

      // The handle also has an id, and a rollback result also has
      // rollback: true, so compare the nested objects partially.
      Assert.partialDeepStrictEqual(tx0.handle, { name: 'postgres' })
      Assert.partialDeepStrictEqual(tx0.result, { done: false })
      // console.log(tx0)
      // console.dir(tx0.trace)

      let foos = await si.entity('foo').list$()
      Assert.equal(foos.length, 0)
    })


    it('rollback-on-error', async () => {
      si.message('foo:red', async function foo_red(msg) {
        await this.entity('foo').data$({p1:'t1'}).save$()
        throw new Error('BAD')
        await this.entity('foo').data$({p1:'t2'}).save$()
        return {ok:true}
      })

      let s0 = await si.entity.begin()

      // console.log(s0.entity)
      
      try {
        await s0.post('foo:red')
        Assert.fail('the action should fail')
      }
      catch(err) {
        // console.log(err.message)

        // Data NOT saved as rolled back
        let foos = await s0.entity('foo').list$()
        // console.log('FOOS', foos)
        Assert.equal(foos.length, 0)
      
        let t0 = s0.entity.state()
        // console.log(t0.transaction.trace)
        Assert.equal(t0.transaction.trace.length, 1)
      }
    })

    

    // TODO: preserved in children
    
  })

  
  describe('postgres store API V2.0.0', function () {
    const si = makeSenecaForTest()

    before(() => {
      return new Promise(done => {
        si.ready(done)
      })
    })

    beforeEach(clearDb(si))

    afterEach(clearDb(si))

    beforeEach(() => new Promise((resolve, reject) => {
      const Product = si.make('products')

      return Async.series(
        [
          function clear(next) {
            Product.remove$({all$: true}, next)
          },

          function create(next) {
            const products = [
              Product.make$({label: 'apple', price: '100'}),
              Product.make$({label: 'pear', price: '200'}),
              Product.make$({label: 'cherry', price: '300'})
            ]

            function saveproduct(product, next) {
              product.save$(next)
            }

            Async.forEach(products, saveproduct, next)
          }
        ],

        function (err) {
          if (err) {
            return reject(err)
          }

          return resolve()
        }
      )
    }))

    it('use not equal ne$', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({price: {ne$: '200'}, sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 2)
          Assert.equal(lst[0].label, 'apple')
          Assert.equal(lst[1].label, 'cherry')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use not equal ne$ string', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({label: {ne$: 'pear'}, sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 2)
          Assert.equal(lst[0].label, 'apple')
          Assert.equal(lst[1].label, 'cherry')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use eq$', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({price: {eq$: '200'}}, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 1)
          Assert.equal(lst[0].label, 'pear')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use eq$ string', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({label: {eq$: 'pear'}}, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 1)
          Assert.equal(lst[0].label, 'pear')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use gte$', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({price: {gte$: '200'}, sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 2)
          Assert.equal(lst[0].label, 'pear')
          Assert.equal(lst[1].label, 'cherry')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use gt$', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({price: {gt$: '200'}, sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 1)
          Assert.equal(lst[0].label, 'cherry')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use lte$', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({price: {lte$: '200'}, sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 2)
          Assert.equal(lst[0].label, 'apple')
          Assert.equal(lst[1].label, 'pear')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use lt$', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({price: {lt$: '200'}, sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 1)
          Assert.equal(lst[0].label, 'apple')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use in$', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({price: {in$: ['200', '300']}, sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 2)
          Assert.equal(lst[0].label, 'pear')
          Assert.equal(lst[1].label, 'cherry')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use in$ string', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({label: {in$: ['cherry', 'pear']}, sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 2)
          Assert.equal(lst[0].label, 'pear')
          Assert.equal(lst[1].label, 'cherry')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use in$ one matching', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({price: {in$: ['200', '500', '700']}, sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 1)
          Assert.equal(lst[0].label, 'pear')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use in$ no matching', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({price: {in$: ['250', '500', '700']}, sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.ifError(err)
          Assert.equal(lst.length, 0)
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use nin$ three matching', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({price: {nin$: ['250', '500', '700']}, sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return(err)
        }

        try {
          Assert.equal(lst.length, 3)
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use nin$ one matching', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({price: {nin$: ['200', '500', '300']}, sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return(err)
        }

        try {
          Assert.equal(lst.length, 1)
          Assert.equal(lst[0].label, 'apple')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use complex in$ and nin$', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({
        price: {nin$: ['250', '500', '300'],
          in$: ['200', '300']
        },
        sort$: {price: 1}
      }, function (err, lst) {
        if (err) {
          return(err)
        }

        try {
          Assert.equal(lst.length, 1)
          Assert.equal(lst[0].label, 'pear')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use nin$ string', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({label: {nin$: ['cherry', 'pear']}, sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return(err)
        }

        try {
          Assert.equal(lst.length, 1)
          Assert.equal(lst[0].label, 'apple')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use or$', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({or$: [{label: 'cherry'}, {price: '200'}], sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return(err)
        }

        try {
          Assert.equal(lst.length, 2)
          Assert.equal(lst[0].label, 'pear')
          Assert.equal(lst[1].label, 'cherry')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use and$', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({and$: [{label: 'cherry'}, {price: '300'}], sort$: {price: 1}}, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 1)
          Assert.equal(lst[0].label, 'cherry')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use and$ & or$', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({
        or$: [{price: {gte$: '200'}}, {and$: [{label: 'cherry'}, {price: '300'}]}],
        sort$: {price: 1}
      }, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 2)
          Assert.equal(lst[0].label, 'pear')
          Assert.equal(lst[1].label, 'cherry')
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use and$ & or$ and limit$', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({
        or$: [{price: {gte$: '200'}}, {and$: [{label: 'cherry'}, {price: '300'}]}],
        sort$: {price: 1},
        limit$: 1,
        fields$: ['label']
      }, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 1)
          Assert.equal(lst[0].label, 'pear')
          Assert.ok(lst[0].price == null)
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    it('use and$ & or$ and limit$, fields$ and skip$', () => new Promise((resolve, reject) => {
      const product = si.make('products')

      return product.list$({
        price: {gte$: '200'},
        sort$: {price: 1},
        limit$: 1,
        fields$: ['label'],
        skip$: 1
      }, function (err, lst) {
        if (err) {
          return reject(err)
        }

        try {
          Assert.equal(lst.length, 1)
          Assert.equal(lst[0].label, 'cherry')
          Assert.ok(lst[0].price == null)
        } catch (err) {
          return reject(err)
        }

        return resolve()
      })
    }))

    describe('#save$', () => {
      describe('auto_increment$:true', () => {
        describe('normally', () => {
          it('relies on the database to generate the id', () => new Promise((resolve, reject) => {
            si.make('auto_incrementors')
              .data$({ value: 37 })
              .save$({ auto_increment$: true }, function (err, ent) {
                if (err) {
                  return reject(err)
                }

                try {
                  Assert.ok(ent != null)
                  Assert.equal(typeof ent.id, 'number')
                  Assert.equal(ent.value, 37)
                } catch (err) {
                  return reject(err)
                }

                return si.make('auto_incrementors').load$(ent.id, function (err, ent) {
                  if (err) {
                    return reject(err)
                  }

                  try {
                    Assert.ok(ent != null)
                    Assert.equal(typeof ent.id, 'number')
                    Assert.equal(ent.value, 37)
                  } catch (err) {
                    return reject(err)
                  }

                  return resolve()
                })
              })
          }))
        })

        describe('when upserting', () => {
          describe('no match exists', () => {
            it('relies on the database to generate the id', () => new Promise((resolve, reject) => {
              si.make('auto_incrementors')
                .data$({ value: 37 })
                .save$({ auto_increment$: true, upsert$: ['value'] }, function (err, ent) {
                  if (err) {
                    return reject(err)
                  }

                  try {
                    Assert.ok(ent != null)
                    Assert.equal(typeof ent.id, 'number')
                    Assert.equal(ent.value, 37)
                  } catch (err) {
                    return reject(err)
                  }

                  return si.make('auto_incrementors').load$(ent.id, function (err, ent) {
                    if (err) {
                      return reject(err)
                    }

                    try {
                      Assert.ok(ent != null)
                      Assert.equal(typeof ent.id, 'number')
                      Assert.equal(ent.value, 37)
                    } catch (err) {
                      return reject(err)
                    }

                    return resolve()
                  })
                })
            }))
          })
        })
      })
    })
  })

  describe('Column Names conversions', function () {
    describe('Default CamelCase to snake_case conversion', function () {
      const si = makeSenecaForTest()

      before(() => {
        return new Promise(done => {
          si.ready(done)
        })
      })

      beforeEach(clearDb(si))

      beforeEach(createEntities(si, 'foo', [{
        fooBar: 'fooBar',
        bar_foo: 'bar_foo'
      }]))

      it('should not alter CamelCase column names, in list$', () => new Promise((resolve, reject) => {
        const foo = si.make('foo')

        return foo.list$({native$: 'SELECT * FROM foo WHERE "fooBar" = \'fooBar\''}, function (err, res) {
          if (err) {
            return reject(err)
          }

          try {
            Assert.equal(res.length, 1)
            Assert.equal(res[0].fooBar, 'fooBar')
          } catch (err) {
            return reject(err)
          }

          return resolve()
        })
      }))

      it('should not alter snake_case column names, in list$', () => new Promise((resolve, reject) => {
        const foo = si.make('foo')

        return foo.list$({native$: 'SELECT * FROM foo WHERE bar_foo = \'bar_foo\''}, function (err, res) {
          if (err) {
            return reject(err)
          }

          try {
            Assert.equal(res.length, 1)
            Assert.equal(res[0].bar_foo, 'bar_foo')

            return resolve()
          } catch (err) {
            return reject(err)
          }
        })
      }))

      it('should not alter snake_case column names, in list$', () => new Promise((resolve, reject) => {
        const foo = si.make('foo')

        return foo.list$({ bar_foo: 'bar_foo' }, function (err, res) {
          if (err) {
            return reject(err)
          }

          try {
            Assert.equal(res.length, 1)
            Assert.equal(res[0].bar_foo, 'bar_foo')
          } catch (err) {
            return reject(err)
          }

          return resolve()
        })
      }))
    })

    describe('Custom CamelCase to snake_case conversion', function () {
      const si = makeSenecaForTest({
        postgres_opts: {
          toColumnName: camelToSnakeCase,
          fromColumnName: snakeToCamelCase
        }
      })

      before(() => {
        return new Promise(done => {
          si.ready(done)
        })
      })

      beforeEach(clearDb(si))

      beforeEach(createEntities(si, 'foo', [{
        barFoo: 'barFoo'
      }]))

      it('should convert the CamelCase column name to snake case, in list$', () => new Promise((resolve, reject) => {
        const foo = si.make('foo')

        return foo.list$({native$: 'SELECT * FROM foo WHERE "bar_foo" = \'barFoo\''}, function (err, res) {
          if (err) {
            return reject(err)
          }

          try {
            Assert.equal(res.length, 1)
            Assert.equal(res[0].barFoo, 'barFoo')
          } catch (err) {
            return reject(err)
          }

          return resolve()
        })
      }))

      it('should convert the CamelCase column name to snake case, in list$', () => new Promise((resolve, reject) => {
        const foo = si.make('foo')

        return foo.list$({ barFoo: 'barFoo' }, function (err, res) {
          if (err) {
            return reject(err)
          }

          try {
            Assert.equal(res.length, 1)
            Assert.equal(res[0].barFoo, 'barFoo')
          } catch (err) {
            return reject(err)
          }

          return resolve()
        })
      }))


      const UpperCaseRegExp = /[A-Z]/g

      // Replace "camelCase" with "camel_case"
      function camelToSnakeCase (field) {
        UpperCaseRegExp.lastIndex = 0
        return field.replace(UpperCaseRegExp, function (str, offset) {
          return ('_' + str.toLowerCase())
        })
      }

      // Replace "snake_case" with "snakeCase"
      function snakeToCamelCase (column) {
        const arr = column.split('_')
        let field = arr[0]

        for (let i = 1; i < arr.length; i++) {
          field += arr[i][0].toUpperCase() + arr[i].slice(1, arr[i].length)
        }

        return field
      }
    })
  })
})

function makeSenecaForTest(opts = {}) {
  const si = Seneca().test()

  const {
    entity = '@seneca/entity',
    entity_opts = {},
    postgres_opts = {}
  } = opts

  si.use(entity, {
    mem_store: false,
    ...entity_opts
  })

  si.use(PgStore, { ...DbConfig, ...postgres_opts })

  return si
}

function clearDb(si) {
  return () => new Promise(done => {
    Async.series([
      function clearFoo(next) {
        si.make('foo').remove$({ all$: true }, next)
      },

      function clearBar(next) {
        si.make('zen', 'moon', 'bar').remove$({ all$: true }, next)
      },

      function clearProduct(next) {
        si.make('products').remove$({ all$: true }, next)
      },

      function clearAutoIncrementors(next) {
        si.make('auto_incrementors').remove$({ all$: true }, next)
      }
    ], done)
  })
}

function createEntities(si, name, data) {
  return () => {
    return new Promise((done) => {
      Async.each(
        data,
        function (el, next) {
          si.make$(name, el).save$(next)
        },
        done
      )
    })
  }
}

function sortBy(ary, f) {
  return [...ary].sort((a, b) => {
    const x = f(a)
    const y = f(b)

    if (x < y) {
      return -1
    }

    if (x > y) {
      return 1
    }

    return 0
  })
}

