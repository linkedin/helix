const clusterApi = '/api/helix/helix.default/clusters';

describe('Search highlights', () => {
  beforeEach(() => {
    cy.viewport(1440, 900);
    cy.intercept('GET', clusterApi, { clusters: ['Demo', 'DemoBackup'] });
    cy.intercept('GET', '/api/user/can', { body: true });
    cy.intercept('GET', `${clusterApi}/Demo`, { id: 'Demo', instances: [] });
    cy.intercept('GET', `${clusterApi}/Demo/configs`, {
      id: 'Demo',
      simpleFields: { acmEndpoint: 'https://Demo.example', unrelated: 'other' },
      listFields: { endpoints: ['Demo.[x]', 'another'] },
      mapFields: { endpointMap: { 'first.[x]': 'Demo.[x]' } },
    }).as('config');
    cy.visit('/helix.default/Demo/configs');
    cy.wait('@config');
  });

  it('highlights configuration keys and nested values, including literal punctuation', () => {
    const filter = () => cy.get('hi-node-viewer .search-form-field input');
    filter().type('acmEnd');
    cy.contains('hi-node-viewer mark', /^acmEnd$/).should('be.visible');
    cy.contains('hi-node-viewer', 'unrelated').should('not.exist');
    cy.contains('button', 'Tree View').click();
    cy.contains('button', 'Table View').click();
    filter().should('have.value', 'acmEnd');

    filter().clear().type('.[x]');
    cy.get('hi-node-viewer hi-data-table mark').should(($marks) => {
      expect($marks).to.have.length(3);
      expect([...$marks].map((mark) => mark.textContent)).to.deep.equal([
        '.[x]',
        '.[x]',
        '.[x]',
      ]);
    });

    cy.contains('button', 'Locked').click();
    filter().clear().type('demo');
    cy.contains('hi-input-inline .inline-edit mark', /^Demo$/).should(
      'be.visible',
    );
    cy.contains('hi-input-inline .inline-edit', 'https://Demo.example').click();
    cy.get('hi-input-inline input').should(
      'have.value',
      'https://Demo.example',
    );
    cy.contains('button', 'Discard').click();
    filter().clear();
    cy.get('hi-node-viewer mark').should('not.exist');
    cy.contains('hi-node-viewer', 'unrelated').should('be.visible');
  });

  it('honors the sidebar case toggle and removes highlights when cleared', () => {
    const filter = () => cy.get('input[aria-label="Filter clusters"]');
    filter().type('dem');
    cy.get('h4[title="Demo"] mark').should('have.text', 'Dem');
    cy.get('button[title="Match case"]').click();
    cy.get('h4[title="Demo"]').should('not.exist');
    filter().clear().type('Dem');
    cy.get('h4[title="DemoBackup"] mark').should('have.text', 'Dem');
    filter().clear();
    cy.get('h4[title="DemoBackup"] mark').should('not.exist');
  });
});
