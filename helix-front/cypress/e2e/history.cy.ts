describe('Instance history', () => {
  it('Copies the exact epoch time from either history row', () => {
    const api = '/api/helix/helix.default/clusters';
    const instance = `${api}/Demo/instances/host_1`;
    cy.intercept('GET', api, { clusters: ['Demo'] });
    cy.intercept('GET', '/api/user/can', { body: false });
    cy.intercept('GET', instance, {
      id: 'host_1',
      config: { simpleFields: {} },
    });
    cy.intercept('GET', `${instance}/history`, {
      listFields: {
        HISTORY: ['{SESSION=abc,TIME=1700000000123}'],
        OFFLINE: ['2023-11-15T00:00:00:456'],
      },
    });

    const copied: string[] = [];
    cy.visit('/helix.default/Demo/instances/host_1/history', {
      onBeforeLoad(win) {
        cy.stub(win.document, 'execCommand').callsFake((command: string) => {
          expect(command).to.equal('copy');
          const field = win.document.querySelector('textarea');
          copied.push(
            field.value.slice(field.selectionStart, field.selectionEnd),
          );
          return true;
        });
      },
    });

    const copyButton = 'button[aria-label="Copy epoch time"]';
    cy.contains('datatable-body-row', 'Offline').find(copyButton).click();
    cy.contains('datatable-body-row', 'Online').find(copyButton).click();
    cy.then(() => {
      expect(copied).to.deep.equal(['1700006400456', '1700000000123']);
    });
  });
});
